//! Whether a run's last model step was cut at the provider's output limit.
//!
//! A model that spends its whole output allowance, often on reasoning, ends its
//! run with an empty or half-written reply. Broca still reports the run as
//! `completed`, and the cause shows only in a finish member: `run.status` (and a
//! `run_finished` unit) carries `final_step_finish_reason`, while `run.result`
//! carries `finish`. Both are read here, so every caller that judges a model's
//! reply sees the same verdict instead of reading a cut reply as an ordinary
//! invalid or empty one.

use serde_json::Value;

/// The finish value Broca normalizes every provider's output-limit stop to
/// (Anthropic `max_tokens`, OpenAI `length`, Gemini `MAX_TOKENS`, ...).
pub const LENGTH_FINISH: &str = "length";

/// The provider finish value of the last step in a `run.status` reply or a
/// `run_finished` unit, verbatim, when the reply carries it.
pub fn finish_reason_of(value: &Value) -> Option<&str> {
    value
        .get("final_step_finish_reason")
        .or_else(|| value.get("finalStepFinishReason"))
        .and_then(Value::as_str)
}

fn is_length(finish: Option<&str>) -> bool {
    finish.is_some_and(|finish| finish.trim().eq_ignore_ascii_case(LENGTH_FINISH))
}

/// Three consecutive steps that reach the output limit with incomplete tool
/// calls end the run with a typed error. The error still identifies the
/// output limit when the reply omits the optional finish reason.
pub(super) fn is_output_limit(finish: Option<&str>, error: Option<&Value>) -> bool {
    is_length(finish)
        || error.and_then(|error| error["provider_code"].as_str())
            == Some(cortexkit_role_llm_runner::errors::provider_codes::OUTPUT_LIMIT)
}

/// Whether `run.status` (or the `run_finished` unit it was built from) reports
/// the run's last step as cut at the output limit.
pub fn status_cut_at_output_limit(status: &Value) -> bool {
    is_output_limit(finish_reason_of(status), status.get("error"))
}

/// Whether a `run.result` value reports the run's last step as cut at the
/// output limit.
///
/// `run.result` names the cause `finish`; the `final_step_finish_reason` member
/// is read too, because some runner versions serve a shared `finish` member with
/// that meaning. Members this reader does not know are ignored.
pub fn result_cut_at_output_limit(result: &Value) -> bool {
    is_output_limit(finish_reason_of(result), result.get("error"))
        || is_length(result.get("finish").and_then(Value::as_str))
}

/// Whether either of a run's two Broca replies (its `run.status` snapshot and
/// its `run.result`) reports the last step cut at the output limit.
pub fn run_cut_at_output_limit(status: Option<&Value>, result: Option<&Value>) -> bool {
    status.is_some_and(status_cut_at_output_limit) || result.is_some_and(result_cut_at_output_limit)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_length_finish_is_cut_and_every_other_finish_is_not() {
        assert!(result_cut_at_output_limit(
            &serde_json::json!({"finish": "length"})
        ));
        assert!(result_cut_at_output_limit(
            &serde_json::json!({"finish": "Length"})
        ));
        for finish in ["stop", "tool_calls", "content_filter", "max_steps"] {
            assert!(
                !result_cut_at_output_limit(&serde_json::json!({ "finish": finish })),
                "{finish} is not an output-limit stop"
            );
        }
        // A run that reports no finish member at all was not cut.
        assert!(!result_cut_at_output_limit(
            &serde_json::json!({"state": "completed"})
        ));
    }

    #[test]
    fn either_reply_shape_names_the_same_cause() {
        assert!(status_cut_at_output_limit(
            &serde_json::json!({"final_step_finish_reason": "length"})
        ));
        assert!(result_cut_at_output_limit(
            &serde_json::json!({"final_step_finish_reason": "length"})
        ));
        assert!(!status_cut_at_output_limit(
            &serde_json::json!({"final_step_finish_reason": "stop"})
        ));
        assert!(run_cut_at_output_limit(
            Some(&serde_json::json!({"final_step_finish_reason": "length"})),
            Some(&serde_json::json!({"state": "completed"}))
        ));
        // An unknown member is not a failure to decode: other runs carry many.
        assert!(result_cut_at_output_limit(&serde_json::json!({
            "finish": "length", "future_member": {"unexpected": [1, 2, 3]}
        })));
        assert!(!run_cut_at_output_limit(None, None));
    }

    #[test]
    fn output_limit_error_is_recognized_without_a_finish_reason() {
        use crate::broca_runaway_loop_samples::{Case, SAMPLES};

        for sample in SAMPLES {
            let mut status = sample.status_answer();
            status
                .as_object_mut()
                .unwrap()
                .remove("final_step_finish_reason");
            let expected = sample.case == Case::OutputLimit;
            assert_eq!(
                status_cut_at_output_limit(&status),
                expected,
                "{}",
                sample.name
            );
            assert_eq!(
                result_cut_at_output_limit(&status),
                expected,
                "{}",
                sample.name
            );
            let snapshot = super::super::decode_run_status_reply_for_test(status);
            assert_eq!(snapshot.cut_at_output_limit(), expected, "{}", sample.name);
        }
    }
}

impl super::LlmRunnerRunResult {
    /// Whether this result's final model step stopped at the output limit.
    pub fn cut_at_output_limit(&self) -> bool {
        is_output_limit(
            self.finish_member.as_ref().and_then(Value::as_str),
            self.error.as_ref(),
        )
    }
}

/// Preserve the runner's raw finish value. Some versions use the same member
/// name in `run.result` as they do in `run.status`.
pub(super) fn result_finish_member(body: &Value) -> Option<Value> {
    body.get("finish")
        .filter(|finish| !finish.is_null())
        .cloned()
        .or_else(|| finish_reason_of(body).map(|finish| Value::String(finish.into())))
}

impl super::LlmRunnerStatusSnapshot {
    /// Whether the run's last step was cut at the output limit, so an empty or
    /// half-written reply is the budget's fault rather than the model's answer.
    pub fn cut_at_output_limit(&self) -> bool {
        is_output_limit(
            self.final_step_finish_reason.as_deref(),
            self.error.as_ref(),
        )
    }
}
