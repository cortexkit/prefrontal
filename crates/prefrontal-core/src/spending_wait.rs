//! Spending checks that cannot give a verdict yet. Neither wait means a limit was reached.

use serde_json::Value;

pub const SPENDING_SEND_STATUS_LOSS_MS: i64 = 30 * 60_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SpendingWait {
    CheckUnavailable,
    Unsettled,
}

impl SpendingWait {
    const WORDS: &[(Self, &str, &str, &str)] = &[
        (
            Self::CheckUnavailable,
            "spend_check",
            "spend_check_unavailable",
            "spend_check_pause",
        ),
        (
            Self::Unsettled,
            "spending_unsettled",
            "spending_unsettled",
            "spending_unsettled_pause",
        ),
    ];

    pub fn all() -> impl Iterator<Item = Self> {
        Self::WORDS.iter().map(|row| row.0)
    }

    pub fn from_reason(reason: &str) -> Option<Self> {
        Self::all().find(|wait| wait.reason() == reason)
    }

    pub fn from_code(code: &str) -> Option<Self> {
        Self::all().find(|wait| wait.code() == code)
    }

    pub fn from_run_error(error: &Value) -> Option<Self> {
        Self::from_code(
            error["provider_code"]
                .as_str()
                .or_else(|| error["code"].as_str())?,
        )
    }

    /// Only a final receipt with no delivery evidence permits a new send.
    pub fn from_undelivered_send(send: &Value) -> Option<Self> {
        if send["state"] != "not_delivered" || !send["delivered"].is_null() {
            return None;
        }
        Self::from_code(send["reason"].as_str()?)
    }

    pub fn reason(self) -> &'static str {
        self.words().1
    }

    pub fn code(self) -> &'static str {
        self.words().2
    }

    pub fn progress_key(self) -> &'static str {
        self.words().3
    }

    fn words(self) -> &'static (Self, &'static str, &'static str, &'static str) {
        Self::WORDS
            .iter()
            .find(|row| row.0 == self)
            .expect("every spending wait has wire words")
    }
}
