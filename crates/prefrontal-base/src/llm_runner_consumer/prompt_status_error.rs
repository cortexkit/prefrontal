use super::LlmRunnerConsumerError;

#[derive(Debug)]
pub struct PromptStatusReadError {
    pub retryable: bool,
    pub session_gone: bool,
    pub reason: String,
}

pub fn session_read_gone(error: &LlmRunnerConsumerError) -> bool {
    matches!(error, LlmRunnerConsumerError::Module { code, .. } if session_gone_code(code))
}

pub(super) fn session_gone_code(code: &str) -> bool {
    matches!(
        code,
        "unknown_session" | "session_not_found" | "session_gone" | "session_deleted" | "expired"
    )
}
