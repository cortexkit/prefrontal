//! Model Runner's answers while a queued message waits for the credential vault,
//! recorded from its serving code. The README beside them explains each file.
use serde_json::Value;

macro_rules! answer {
    ($name:literal) => {
        include_bytes!(concat!(
            "../../../../test-vectors/broca-vault-wait-v1/",
            $name
        ))
    };
}

pub const CODE: &str = "credential_vault_unavailable";
pub const RUN: &str = "sample-waiting-run";

fn result(answer: &[u8]) -> Value {
    serde_json::from_slice::<Value>(answer).unwrap()["result"].clone()
}

pub fn pending() -> [Value; 2] {
    [
        result(answer!("waiting.session_send.json")),
        result(answer!("waiting.session_send_status.json")),
    ]
}

pub fn not_delivered() -> [Value; 2] {
    [
        result(answer!("ended.session_send.json")),
        result(answer!("ended.session_send_status.json")),
    ]
}

/// `run.status` of [`RUN`]. The answer doesn't repeat the run it was asked about.
pub fn run_error() -> Value {
    result(answer!("ended.run_status.json"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::llm_runner_consumer::{refusal_rule, RunnerSendWait};

    #[test]
    fn vault_wait_progress_describes_the_actual_wait_reason() {
        for reply in pending() {
            let mut wait = RunnerSendWait::from_pending(&reply).unwrap();
            assert_eq!(wait.reason, CODE);
            assert_eq!(wait.deadline_ms.unwrap() - wait.since_ms, 300_000);
            assert_eq!(wait.expires_at_ms(), 1_800_000_302_000);
            assert_eq!(
                wait.progress(),
                "the Credential Vault is restarting, so the message can't start yet; waiting until 2027-01-15T08:05:00Z"
            );
            wait.reason = "runner_restart".into();
            assert_eq!(
                wait.progress(),
                "the model runner is restarting; waiting until 2027-01-15T08:05:00Z"
            );
            wait.reason = "future_hold".into();
            assert_eq!(
                wait.progress(),
                "the model runner is holding the message (future_hold); waiting until 2027-01-15T08:05:00Z"
            );
        }
    }

    #[test]
    fn vault_wait_run_error_is_retryable_but_not_an_account_wait() {
        let run = run_error();
        let code = run["error"]["provider_code"].as_str().unwrap();
        assert_eq!(code, CODE);
        assert!(refusal_rule::retryable_refusal_code(code), "{code}");
        assert!(!refusal_rule::wait_refusal_code(code), "{code}");
    }

    #[test]
    fn vault_wait_send_answers_decode_as_waiting_and_then_undelivered() {
        use crate::llm_runner_consumer::{decode_send_reply_envelope, LlmRunnerSendResponse};
        for (method, waiting, ended) in [
            (
                "session.send",
                &answer!("waiting.session_send.json")[..],
                &answer!("ended.session_send.json")[..],
            ),
            (
                "session.send_status",
                &answer!("waiting.session_send_status.json")[..],
                &answer!("ended.session_send_status.json")[..],
            ),
        ] {
            let waiting = decode_send_reply_envelope(method, waiting).unwrap();
            let wait = waiting.response.runner_wait().unwrap();
            assert_eq!(wait.reason, CODE, "{method}");
            assert_eq!(wait.deadline_ms, Some(1_800_000_300_000), "{method}");
            assert_eq!(waiting.correlation.run_id, None, "{method}");
            let ended = decode_send_reply_envelope(method, ended).unwrap();
            assert_eq!(
                ended.response,
                LlmRunnerSendResponse::NotDelivered {
                    reason: CODE.into()
                },
                "{method}"
            );
            assert_eq!(ended.correlation.run_id.as_deref(), Some(RUN), "{method}");
        }
    }

    #[test]
    fn vault_wait_heads_and_run_name_a_run_that_never_started() {
        use cortexkit_role_llm_runner::{read::HeadMeta, wire::read_reply};
        let waiting: HeadMeta = read_reply(answer!("waiting.session_head.json")).unwrap();
        assert!(waiting.last_run_error.is_none());
        assert_eq!(waiting.last_run_state.unwrap().run_id, "sample-earlier-run");
        let ended: HeadMeta = read_reply(answer!("ended.session_head.json")).unwrap();
        assert_eq!(ended.last_run_state.unwrap().run_id, RUN);
        let error = serde_json::to_value(ended.last_run_error.unwrap()).unwrap();
        assert!(refusal_rule::vault_admission_error(&error, None));
        let run = run_error();
        assert!(refusal_rule::vault_admission_error(
            &run["error"],
            Some(&run["usage"])
        ));
    }
}
