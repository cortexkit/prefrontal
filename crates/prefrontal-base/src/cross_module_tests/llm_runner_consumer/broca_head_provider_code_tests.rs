use crate::broca_head_provider_code_samples::{Case, SAMPLES};
use serde_json::{json, Value};

mod thalamus_block_order;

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
