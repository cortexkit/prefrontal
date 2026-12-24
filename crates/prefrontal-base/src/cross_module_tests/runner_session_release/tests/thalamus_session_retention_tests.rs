use crate::runner_session_release::tests::thalamus_session_retention_tests::Runner;
use crate::tool_result_diagnostics::{RunnerSource, ToolResultSource};
use serde_json::{json, Value};

macro_rules! sample {
    ($name:literal) => {
        include_bytes!(concat!(
            "../../../../../../test-vectors/thalamus-session-retention-v1/",
            $name,
            ".json"
        ))
        .as_slice()
    };
}

#[tokio::test]
async fn released_head_does_not_reset_the_tool_result_cursor() {
    let (_, runner) = Runner::consumer([
        ("session.head", Ok(sample!("head"))),
        ("session.head", Ok(sample!("head-released"))),
    ]);
    let source = RunnerSource {
        session_id: "bg_retention_probe".into(),
        source_key: "runner:bg_retention_probe".into(),
        port: runner.as_ref(),
        max_bytes: 16 * 1024,
    };
    for _ in 0..2 {
        let scan = source.scan(Value::Null, 1).await.unwrap();
        assert_eq!(
            scan.cursor,
            json!({
                "next_ordinal":2,"history_version":0,"incarnation":"inc_188d1740e5a34f4ea8dfad44db5d88f0"
            })
        );
        assert!(scan.rows.is_empty());
        assert!(!scan.reset);
    }
    runner.assert_complete();
}
