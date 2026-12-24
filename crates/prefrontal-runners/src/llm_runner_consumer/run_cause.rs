//! Small run-state types shared with the worker liveness and recovery code.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "source", rename_all = "snake_case")]
pub enum LlmRunnerRunCause {
    Core { send_id: String },
    OtherSender { send_id: String },
    Host,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MasonAnchorRepairCursor {
    pub session: String,
    pub started_at: i64,
    pub sequence: i64,
}
