use cortexkit_role_budget::SpendLimitReached;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{LlmRunnerLineageRunState, LlmRunnerStatusSnapshot};

/// Shown wherever a worker is paused by a spend limit; the limit itself rides in `spendLimit`.
pub const SPEND_LIMIT_PAUSE_LABEL: &str =
    "paused at a spend limit; resumes when the limit is raised, its card is approved, or the period resets";

/// Why Broca paused a run. Keep unknown reasons verbatim so the operator still sees them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LlmRunnerPauseReason {
    /// The provider credential expired or was revoked mid-run; the run resumes after re-auth.
    AuthRequired,
    /// Broca resumes the same run after a graceful process restart.
    Restart,
    AccountLimit,
    SpendLimit,
    Other(String),
}

impl LlmRunnerPauseReason {
    pub fn from_wire(reason: &str) -> Option<Self> {
        let reason = reason.trim();
        if reason.is_empty() {
            return None;
        }
        Some(match reason {
            "auth_required" | "AuthRequired" | "authRequired" => Self::AuthRequired,
            "restart" => Self::Restart,
            "account_limit" => Self::AccountLimit,
            "spend_limit" => Self::SpendLimit,
            other => Self::Other(other.to_string()),
        })
    }

    /// The action an operator has to take for the run to continue.
    pub fn operator_action(&self) -> String {
        match self {
            Self::AuthRequired => {
                "the provider credential needs re-authentication; the run resumes after re-auth"
                    .to_string()
            }
            Self::Other(reason) => format!("Broca paused the run with reason {reason}"),
            Self::Restart => "waiting for Broca to resume the same run after restart".to_string(),
            Self::AccountLimit => "paused at an account usage limit".to_string(),
            Self::SpendLimit => SPEND_LIMIT_PAUSE_LABEL.to_owned(),
        }
    }
}

/// Prefer the additive pause field; older replies used `reason`, or omitted both for auth.
pub fn wire_pause_reason(
    pause_reason: Option<&str>,
    legacy_reason: Option<&str>,
) -> LlmRunnerPauseReason {
    match pause_reason.or(legacy_reason) {
        Some(reason) => LlmRunnerPauseReason::from_wire(reason)
            .unwrap_or_else(|| LlmRunnerPauseReason::Other(reason.to_string())),
        None => LlmRunnerPauseReason::AuthRequired,
    }
}

pub(super) fn decode_spend_limit(value: Option<&Value>) -> Option<SpendLimitReached> {
    serde_json::from_value(value?.clone()).ok()
}

pub(super) fn deserialize_spend_limit<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<SpendLimitReached>, D::Error> {
    let value = Value::deserialize(deserializer)?;
    Ok(serde_json::from_value(value).ok())
}

impl LlmRunnerStatusSnapshot {
    pub fn is_account_limit_pause(&self) -> bool {
        !self.is_sleep_wait()
            && self.state == Some(LlmRunnerLineageRunState::Paused)
            && self.pause_reason == Some(LlmRunnerPauseReason::AccountLimit)
    }

    pub fn is_spend_limit_pause(&self) -> bool {
        !self.is_sleep_wait()
            && self.state == Some(LlmRunnerLineageRunState::Paused)
            && self.pause_reason == Some(LlmRunnerPauseReason::SpendLimit)
    }

    pub fn limit_pause_label(&self) -> Option<String> {
        if self.is_spend_limit_pause() {
            Some(SPEND_LIMIT_PAUSE_LABEL.to_owned())
        } else {
            self.account_limit_label()
        }
    }
}
