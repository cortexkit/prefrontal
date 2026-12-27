use cortexkit_role_budget::SpendLimitReached;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{LlmRunnerCancelOrigin, LlmRunnerLineageRunState, LlmRunnerStatusSnapshot};
pub use prefrontal_core::spending_wait::SpendingWait;

/// How one Broca run ended (or why it is paused), with the details the bare lineage state
/// cannot carry. Renderers use this to name the tool calls a person has to check after an
/// interrupted run, and to tell "we stopped it" from "another caller stopped it".
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LlmRunnerRunOutcome {
    pub run_id: Option<String>,
    pub state: LlmRunnerLineageRunState,
    /// Set for a cancelled run, and for an interrupted run while this process was cancelling it.
    pub cancel_origin: Option<LlmRunnerCancelOrigin>,
    /// Broca's `indeterminate_tool_calls`, verbatim: the tool calls whose side effects may
    /// have happened without a durable result. `None` when Broca sent none; an empty list is
    /// Broca's proof that no call was in doubt.
    pub indeterminate_tool_calls: Option<Vec<String>>,
    pub pause_reason: Option<LlmRunnerPauseReason>,
    pub spend_limit: Option<SpendLimitReached>,
}

/// Shown wherever a worker is paused by a spend limit; the limit itself rides in `spendLimit`.
pub const SPEND_LIMIT_PAUSE_LABEL: &str =
    "paused at a spend limit; resumes when the limit is raised, its card is approved, or the period resets";
pub fn spending_wait_pause_label(wait: SpendingWait) -> &'static str {
    match wait {
        SpendingWait::CheckUnavailable => "waits because spending limits can't be checked right now; goes on by itself as soon as they can",
        SpendingWait::Unsettled => "waits until earlier spending is added up; goes on by itself",
    }
}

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
            Self::Other(reason) => SpendingWait::from_reason(reason).map_or_else(
                || format!("Broca paused the run with reason {reason}"),
                |wait| spending_wait_pause_label(wait).to_owned(),
            ),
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

    pub fn spending_wait_pause(&self) -> Option<SpendingWait> {
        if self.state != Some(LlmRunnerLineageRunState::Paused)
            || self
                .awaits
                .as_ref()
                .is_some_and(|wait| wait.party != "runner")
        {
            return None;
        }
        SpendingWait::from_reason(self.runner_wait_reason().or(match &self.pause_reason {
            Some(LlmRunnerPauseReason::Other(reason)) => Some(reason.as_str()),
            _ => None,
        })?)
    }

    pub fn is_spending_wait_pause(&self) -> bool {
        self.spending_wait_pause().is_some()
    }

    pub fn limit_pause_label(&self) -> Option<String> {
        if self.is_spend_limit_pause() {
            Some(SPEND_LIMIT_PAUSE_LABEL.to_owned())
        } else {
            self.account_limit_label()
        }
    }
}
