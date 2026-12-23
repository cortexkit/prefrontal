use super::*;
use crate::broca_head_provider_code_samples::{Case, SAMPLES};

struct CapturedHead(&'static [u8]);

impl RawCallTransport for CapturedHead {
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
            assert_eq!(request, json!({"method":"session.head", "params":{}}));
            Ok(self.0.to_vec())
        })
    }
}

#[tokio::test]
async fn head_provider_code_consumer_preserves_all_served_bodies() {
    for sample in SAMPLES {
        let consumer = crate::test_support::runner::consumer_with_raw_call_transport(Arc::new(
            CapturedHead(sample.bytes),
        ));
        let head = consumer
            .session_head(Path::new("/synthetic"), "sample")
            .await
            .unwrap_or_else(|error| panic!("{}: {error}", sample.name));
        assert_eq!(head, sample.head(), "{}", sample.name);
        assert_eq!(
            head["last_run_error"]["provider_code"].as_str(),
            sample.provider_code(),
            "{}",
            sample.name
        );
    }
}

#[test]
fn head_provider_code_typed_head_meta_preserves_error_summary() {
    for sample in SAMPLES {
        let head: cortexkit_role_llm_runner::read::HeadMeta =
            cortexkit_role_llm_runner::wire::read_reply(sample.bytes)
                .unwrap_or_else(|error| panic!("{}: {error}", sample.name));
        let error = head
            .last_run_error
            .as_ref()
            .map(serde_json::to_value)
            .transpose()
            .unwrap();
        if sample.case == Case::Completed {
            assert_eq!(head.last_run_state.as_ref().unwrap().state, "completed");
            assert!(error.is_none(), "{}", sample.name);
            assert!(
                sample.head().get("last_run_error").is_none(),
                "{}",
                sample.name
            );
        } else {
            let error = error.unwrap();
            assert_eq!(error, sample.head()["last_run_error"], "{}", sample.name);
            assert_eq!(
                error["provider_code"].as_str(),
                sample.provider_code(),
                "{}",
                sample.name
            );
            if sample.provider_code().is_none() {
                assert!(error.get("provider_code").is_none(), "{}", sample.name);
            }
            let expected_class = if sample.case == Case::AccountLimit {
                "transient"
            } else {
                "permanent"
            };
            assert_eq!(error["class"], expected_class, "{}", sample.name);
            if sample.case == Case::AccountLimit {
                assert_eq!(error["retry_after_secs"], 120.5, "{}", sample.name);
                assert_eq!(
                    error["resets_at_ms"], 1_800_000_120_500_i64,
                    "{}",
                    sample.name
                );
            }
        }
    }
}

#[test]
fn head_provider_code_entorhinal_terminal_and_release_readers() {
    use crate::entorhinal_sessions::{broca_head_finished, session_released, BrocaSessionEndState};

    for sample in SAMPLES {
        let head = decode_head_reply(parse_envelope("session.head", sample.bytes).unwrap())
            .unwrap_or_else(|error| panic!("{}: {error}", sample.name));
        assert_eq!(
            broca_head_finished(&head).unwrap(),
            BrocaSessionEndState::Finished,
            "{}",
            sample.name
        );
        assert_eq!(session_released(&head), None, "{}", sample.name);
    }
}

#[tokio::test]
async fn head_provider_code_runner_diagnostics_preserves_history_cursor() {
    use crate::runner_head::RunnerHeadPort;
    use crate::tool_result_diagnostics::{RunnerSource, ToolResultSource};
    use subc_protocol::ErrorBody;

    struct HeadPort(&'static [u8]);

    #[async_trait::async_trait]
    impl RunnerHeadPort for HeadPort {
        async fn call(&self, method: &str, params: Value) -> Result<Value, ErrorBody> {
            assert_eq!(method, "session.head");
            assert_eq!(params, json!({}));
            cortexkit_role_llm_runner::wire::read_reply(self.0)
                .map_err(|error| ErrorBody::new("runner_head_reply_invalid", error.to_string()))
        }
    }

    for sample in SAMPLES {
        let port = HeadPort(sample.bytes);
        let source = RunnerSource {
            session_id: "sample".into(),
            source_key: "runner:sample".into(),
            port: &port,
            max_bytes: 64 * 1024,
        };
        let scan = source
            .scan(Value::Null, 1)
            .await
            .unwrap_or_else(|error| panic!("{}: {error}", sample.name));
        let head = sample.head();
        let next = match sample.case {
            Case::Billing => 4,
            Case::AccountLimit => 5,
            Case::PermanentNoCode => 6,
            Case::Completed => 8,
        };
        assert_eq!(
            scan.cursor,
            json!({
                "next_ordinal": next,
                "history_version": head["history_version"],
                "incarnation": head["incarnation"],
            }),
            "{}",
            sample.name
        );
        assert!(scan.rows.is_empty(), "{}", sample.name);
        assert!(!scan.reset, "{}", sample.name);
    }
}

#[path = "broca_limit_window_tests.rs"]
mod limit_window;

#[path = "thalamus_superseded_run_tests.rs"]
mod thalamus_superseded_run;

#[path = "thalamus_block_order_tests.rs"]
mod thalamus_block_order;
