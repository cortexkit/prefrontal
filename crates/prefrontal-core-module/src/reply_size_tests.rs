use super::{guard_response_size, HandlerOutcome};
use serde_json::json;

fn fake_op_reply(payload_bytes: usize) -> Vec<u8> {
    serde_json::to_vec(&json!({
        "result": { "payload": "x".repeat(payload_bytes) }
    }))
    .unwrap()
}

#[test]
fn oversized_reply_is_named_and_replaced_with_typed_error() {
    let body = fake_op_reply(5 * 1024 * 1024);
    let bytes = body.len();
    let mut logs = Vec::new();
    let outcome = guard_response_size(
        HandlerOutcome::Response(body),
        "fake.large",
        10,
        "corr-5",
        Some("session-5"),
        |line| logs.push(line.to_string()),
    );

    assert_eq!(
        logs,
        [format!(
            "[{}] WARN oversized reply: method=fake.large bytes={bytes} channel=10 corr=corr-5 session=session-5", prefrontal_core::MODULE_ID
        )]
    );
    match outcome {
        HandlerOutcome::Error { code, message } => {
            assert_eq!(code, "reply_too_large");
            assert_eq!(
                message,
                format!(
                    "fake.large ran, but its reply was {bytes} bytes, above the 4 MiB transport limit, so the result was not sent; check its effect before retrying, and narrow the request (fewer paths, a smaller page or a lower max_bytes)"
                )
            );
        }
        _ => panic!("oversized fake op reply must become a typed error"),
    }
}

#[test]
fn small_reply_is_preserved_untouched() {
    let expected = fake_op_reply(1024 * 1024);
    let mut logs = Vec::new();
    let outcome = guard_response_size(
        HandlerOutcome::Response(expected.clone()),
        "fake.small",
        10,
        "corr-1",
        None,
        |line| logs.push(line.to_string()),
    );

    assert!(logs.is_empty());
    match outcome {
        HandlerOutcome::Response(body) => assert_eq!(body, expected),
        _ => panic!("small fake op reply must pass through unchanged"),
    }
}
