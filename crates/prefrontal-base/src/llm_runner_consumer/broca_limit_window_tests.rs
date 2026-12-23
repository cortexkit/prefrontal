//! Account-limit replies from Model Runner and Thalamus name which limit window
//! ran out (`limit_window`, llm-runner 0.10.20). These samples pin that
//! prefrontal's run status and session head readers still decode them and keep
//! the window and reset time on the error they pass on.

use super::*;

macro_rules! sample {
    ($name:literal) => {
        include_bytes!(concat!(
            "../../../../test-vectors/broca-limit-window-v1/",
            $name
        )) as &[u8]
    };
}

/// (case, expected `limit_window`, run.status reply, session.head reply)
const CASES: [(&str, Option<&str>, &[u8], &[u8]); 3] = [
    (
        "claude-five-hour",
        Some("five_hour"),
        sample!("claude-five-hour.run_status.json"),
        sample!("claude-five-hour.session_head.json"),
    ),
    (
        "chatgpt-seven-day",
        Some("seven_day"),
        sample!("chatgpt-seven-day.run_status.json"),
        sample!("chatgpt-seven-day.session_head.json"),
    ),
    (
        "unknown-window",
        None,
        sample!("unknown-window.run_status.json"),
        sample!("unknown-window.session_head.json"),
    ),
];

struct CapturedReply {
    status: &'static [u8],
    head: &'static [u8],
}

impl RawCallTransport for CapturedReply {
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
                "session.head" => Ok(self.head.to_vec()),
                method => panic!("unexpected captured-reply request {method}"),
            }
        })
    }
}

fn result(bytes: &[u8]) -> Value {
    serde_json::from_slice::<Value>(bytes).unwrap()["result"].clone()
}

#[tokio::test]
async fn thalamus_limit_window_replies_decode_and_keep_window_and_reset() {
    // v1 carried routing's ask-again time as `resets_at_ms`; v2 keeps it only in
    // `retry_after_secs`, so the run error has no provider reset at all.
    assert_thalamus_limit_window(
        include_bytes!("../../../../test-vectors/thalamus-limit-window-v1/run-status.json"),
        include_bytes!("../../../../test-vectors/thalamus-limit-window-v1/session-head.json"),
    )
    .await;
    assert_thalamus_limit_window(
        include_bytes!("../../../../test-vectors/thalamus-limit-window-v2/run-status.json"),
        include_bytes!("../../../../test-vectors/thalamus-limit-window-v2/session-head.json"),
    )
    .await;
}

fn wrap_thalamus_result(bytes: &[u8]) -> &'static [u8] {
    // Thalamus recorded bare result bodies; the runner wraps them in `result`.
    let body: Value = serde_json::from_slice(bytes).unwrap();
    Box::leak(
        serde_json::to_vec(&json!({ "result": body }))
            .unwrap()
            .into_boxed_slice(),
    )
}

async fn assert_thalamus_limit_window(status: &[u8], head: &[u8]) {
    let status = wrap_thalamus_result(status);
    let head = wrap_thalamus_result(head);
    let consumer =
        crate::test_support::runner::consumer_with_raw_call_transport(Arc::new(CapturedReply {
            status,
            head,
        }));
    let root = Path::new("/synthetic");
    let expected = result(status)["error"].clone();
    assert_eq!(expected["limit_window"], "seven_day");
    let snapshot = consumer
        .status_snapshot(root, "sample", Some("sample-run"))
        .await
        .unwrap();
    assert_eq!(snapshot.error.as_ref(), Some(&expected));
    let lineage: LlmRunnerLineageError = serde_json::from_value(expected.clone()).unwrap();
    assert_eq!(lineage.limit_window.as_deref(), Some("seven_day"));
    assert_eq!(lineage.resets_at_ms, expected["resets_at_ms"].as_i64());
    let quota = broca_quota_exhaustion(&expected, 1_000).expect("read as an account limit");
    // Routing's retry hint alone never becomes an account reset.
    assert_eq!(quota.resets_at_ms, expected["resets_at_ms"].as_i64());
    let served_head = consumer.session_head(root, "sample").await.unwrap();
    assert_eq!(served_head, result(head));
    assert_eq!(served_head["last_run_error"]["limit_window"], "seven_day");
    let typed: cortexkit_role_llm_runner::read::HeadMeta =
        cortexkit_role_llm_runner::wire::read_reply(head).unwrap();
    assert!(typed.last_run_error.is_some());
}

#[tokio::test]
async fn thalamus_chatgpt_usage_limit_status_and_head_keep_the_caller_reset() {
    const RESET: i64 = 1_797_653_100_000;
    let status = wrap_thalamus_result(include_bytes!(
        "../../../../test-vectors/thalamus-chatgpt-usage-limit-v1/run-status.json"
    ));
    let head = wrap_thalamus_result(include_bytes!(
        "../../../../test-vectors/thalamus-chatgpt-usage-limit-v1/session-head.json"
    ));
    let consumer =
        crate::test_support::runner::consumer_with_raw_call_transport(Arc::new(CapturedReply {
            status,
            head,
        }));
    let root = Path::new("/synthetic");
    let snapshot = consumer
        .status_snapshot(root, "sample", Some("run_3e23cafd5945de8e60b80dbb"))
        .await
        .unwrap();
    assert_eq!(snapshot.state, Some(LlmRunnerLineageRunState::Error));
    let awaits = snapshot.awaits.as_ref().unwrap();
    assert_eq!(awaits.party, "caller");
    assert_eq!(awaits.next_ms, Some(RESET as u64));
    assert!(!snapshot.runner_wait_at(RESET - 1));
    assert_eq!(snapshot.orphan_live_run_hold(RESET - 1), (false, None));
    let error = snapshot.error.unwrap();
    assert_eq!(error["class"], "provider_unavailable");
    assert_eq!(error["provider_code"], "account_limit_exhausted");
    assert_eq!(error["provider_detail_code"], "usage_limit_reached");
    assert_eq!(error["limit_window"], "seven_day");
    let quota = broca_quota_exhaustion(&error, RESET - 1).unwrap();
    assert!(!quota.is_billing_wall());
    assert_eq!(quota.resets_at_ms, Some(RESET));

    let served_head = consumer.session_head(root, "sample").await.unwrap();
    assert_eq!(served_head, result(head));
    let typed: cortexkit_role_llm_runner::read::HeadMeta =
        cortexkit_role_llm_runner::wire::read_reply(head).unwrap();
    let error = serde_json::to_value(typed.last_run_error.unwrap()).unwrap();
    assert_eq!(error, served_head["last_run_error"]);
    assert_eq!(error["resets_at_ms"], RESET);
    let run = serde_json::to_value(typed.last_run_state.unwrap()).unwrap();
    assert_eq!(run["state"], "error");
    assert_eq!(run["awaits"]["party"], "caller");
    assert_eq!(run["awaits"]["next_ms"], RESET);
}

#[tokio::test]
async fn limit_window_replies_decode_and_keep_window_and_reset() {
    for (name, window, status, head) in CASES {
        let consumer = crate::test_support::runner::consumer_with_raw_call_transport(Arc::new(
            CapturedReply { status, head },
        ));
        let root = Path::new("/synthetic");
        let expected = result(status)["error"].clone();
        assert_eq!(
            expected.get("limit_window").and_then(Value::as_str),
            window,
            "{name}"
        );

        let snapshot = consumer
            .status_snapshot(root, "sample", Some("sample-run"))
            .await
            .unwrap_or_else(|error| panic!("{name}: {error}"));
        assert_eq!(
            snapshot.state,
            Some(LlmRunnerLineageRunState::Error),
            "{name}"
        );
        assert_eq!(snapshot.error.as_ref(), Some(&expected), "{name}");

        let lineage: LlmRunnerLineageError = serde_json::from_value(expected.clone()).unwrap();
        assert_eq!(lineage.limit_window.as_deref(), window, "{name}");
        assert_eq!(
            lineage.resets_at_ms,
            expected["resets_at_ms"].as_i64(),
            "{name}"
        );
        let quota = broca_quota_exhaustion(&expected, 1_000)
            .unwrap_or_else(|| panic!("{name}: not read as an account limit"));
        assert_eq!(
            quota.resets_at_ms,
            expected["resets_at_ms"].as_i64(),
            "{name}"
        );

        let served_head = consumer
            .session_head(root, "sample")
            .await
            .unwrap_or_else(|error| panic!("{name}: {error}"));
        assert_eq!(served_head, result(head), "{name}");
        // The head carries a summary of the run error, with the same window and reset.
        let summary = &served_head["last_run_error"];
        assert_eq!(
            summary.get("limit_window").and_then(Value::as_str),
            window,
            "{name}"
        );
        assert_eq!(summary["resets_at_ms"], expected["resets_at_ms"], "{name}");
        let typed: cortexkit_role_llm_runner::read::HeadMeta =
            cortexkit_role_llm_runner::wire::read_reply(head)
                .unwrap_or_else(|error| panic!("{name}: typed head: {error}"));
        assert!(typed.last_run_error.is_some(), "{name}");
    }
}
