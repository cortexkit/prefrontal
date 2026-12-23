//! Turns an operation error into the handler's reply. `rooms.signal` refuses a
//! target that isn't a post with `signal_target_not_post`, and the reply then
//! carries the requested `seq` as its detail.

use super::{error_outcome, op_error, HandlerOutcome};
use serde_json::{json, Value};

pub(crate) fn op_error_outcome(op_err: op_error::OpError) -> HandlerOutcome {
    let message = match op_err.retry_after_ms {
        Some(retry_after_ms) => format!("{} (retry_after_ms={})", op_err.message, retry_after_ms),
        None => op_err.message,
    };
    match op_err.detail {
        Some(detail) => HandlerOutcome::ErrorWithDetail {
            code: op_err.code.into(),
            message,
            detail,
        },
        None => error_outcome(op_err.code, message),
    }
}

pub(crate) fn room_signal_seq(method: &str, params: &Value) -> Option<i64> {
    (method == "rooms.signal")
        .then(|| params.get("seq").and_then(Value::as_i64))
        .flatten()
}

pub(crate) fn room_op_error_outcome(
    mut op_err: op_error::OpError,
    signal_seq: Option<i64>,
) -> HandlerOutcome {
    if let Some(seq) = signal_seq {
        if op_err.code == "signal_target_not_post" {
            return HandlerOutcome::ErrorWithDetail {
                code: op_err.code.into(),
                message: op_err.message,
                detail: json!({"seq": seq}),
            };
        }
    }
    add_retry_detail(&mut op_err);
    op_error_outcome(op_err)
}

/// Put a room refusal's retry delay in `detail.retry_after_ms` as a number, the
/// same place a `store_busy` refusal carries it, so apps need not parse the
/// message. The message keeps its "(retry_after_ms=N)" suffix, so readers of
/// the text see no change. A refusal that already has an object `detail` gets
/// the key added beside its other fields; any other `detail` is left alone.
fn add_retry_detail(op_err: &mut op_error::OpError) {
    let Some(retry_after_ms) = op_err.retry_after_ms else {
        return;
    };
    match &mut op_err.detail {
        None | Some(Value::Null) => {
            op_err.detail = Some(json!({"retry_after_ms": retry_after_ms}));
        }
        Some(Value::Object(detail)) => {
            detail
                .entry("retry_after_ms")
                .or_insert_with(|| json!(retry_after_ms));
        }
        Some(_) => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn refusal(detail: Option<Value>, retry_after_ms: Option<i64>) -> op_error::OpError {
        op_error::OpError {
            detail,
            code: "invalid_state",
            message: "Try again in a moment.".into(),
            retry_after_ms,
        }
    }

    #[test]
    fn room_refusal_with_a_delay_carries_it_in_detail_and_keeps_the_message() {
        let outcome = room_op_error_outcome(refusal(None, Some(1000)), None);
        assert_eq!(
            outcome,
            HandlerOutcome::ErrorWithDetail {
                code: "invalid_state".into(),
                message: "Try again in a moment. (retry_after_ms=1000)".into(),
                detail: json!({"retry_after_ms": 1000}),
            }
        );
        let outcome = room_op_error_outcome(
            refusal(Some(json!({"reason": "probe_room_mix"})), Some(250)),
            None,
        );
        let HandlerOutcome::ErrorWithDetail { detail, .. } = outcome else {
            panic!("expected a detail: {outcome:?}");
        };
        assert_eq!(
            detail,
            json!({"reason": "probe_room_mix", "retry_after_ms": 250})
        );
    }

    #[test]
    fn room_refusal_without_a_delay_gains_no_detail() {
        let outcome = room_op_error_outcome(refusal(None, None), None);
        assert!(
            matches!(outcome, HandlerOutcome::Error { .. }),
            "{outcome:?}"
        );
    }
}
