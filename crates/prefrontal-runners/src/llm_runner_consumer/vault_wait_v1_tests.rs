use serde_json::Value;

const SEND: &str = include_str!("../../../../test-vectors/broca-vault-wait-v1/send.json");
const STATUS: &str = include_str!("../../../../test-vectors/broca-vault-wait-v1/send-status.json");
const RESULT: &str = include_str!("../../../../test-vectors/broca-vault-wait-v1/run-result.json");

pub const CODE: &str = "credential_vault_unavailable";

fn reply(file: &str, state: &str) -> Value {
    let vectors: Value = serde_json::from_str(file).unwrap();
    vectors["replies"]
        .as_array()
        .unwrap()
        .iter()
        .find(|case| case["reply"]["state"] == state)
        .unwrap()["reply"]
        .clone()
}

pub fn pending() -> [Value; 2] {
    [reply(SEND, "pending"), reply(STATUS, "pending")]
}

pub fn not_delivered() -> [Value; 2] {
    [reply(SEND, "not_delivered"), reply(STATUS, "not_delivered")]
}

pub fn run_error() -> Value {
    let vectors: Value = serde_json::from_str(RESULT).unwrap();
    vectors["answers"][0]["answer"].clone()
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
            assert_eq!(wait.deadline_ms - wait.since_ms, 300_000);
            assert_eq!(wait.expires_at_ms(), 1_700_000_302_000);
            assert_eq!(
                wait.progress(),
                "the Credential Vault is restarting, so the message can't start yet; waiting until 2023-11-14T22:18:20Z"
            );
            wait.reason = "runner_restart".into();
            assert_eq!(
                wait.progress(),
                "the model runner is restarting; waiting until 2023-11-14T22:18:20Z"
            );
            wait.reason = "future_hold".into();
            assert_eq!(
                wait.progress(),
                "the model runner is holding the message (future_hold); waiting until 2023-11-14T22:18:20Z"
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
}
