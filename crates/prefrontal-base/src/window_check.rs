//! Wire types for the daemon's restart-window check.

use serde::{Deserialize, Serialize};
use serde_json::Value;
use subc_protocol::ErrorBody;

pub const OP: &str = "window.check";
pub const OPERATOR_REQUIRED: &str = "operator_required";
pub const OPERATOR_REFUSAL: &str = "window.check answers only the local operator route, such as `ck` on this computer. Nothing was checked.";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    pub deadline_ms: u64,
    pub canary: bool,
}

impl Request {
    pub fn decode(value: Value) -> Result<Self, ErrorBody> {
        let request = serde_json::from_value::<Self>(value)
            .ok()
            .filter(|request| (5_000..=300_000).contains(&request.deadline_ms))
            .ok_or_else(|| {
                ErrorBody::new(
                    "invalid_params",
                    "window.check needs `deadline_ms`, a whole number from 5000 to 300000, and `canary`, true or false. Nothing was checked.",
                )
            })?;
        Ok(request)
    }
}

#[derive(Serialize)]
pub struct Reply {
    pub live_agents: LiveAgents,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub canary: Option<Canaries>,
}

#[derive(Serialize)]
pub struct LiveAgents {
    pub residences_held_here: u64,
    pub live_head_sessions: usize,
}

#[derive(Serialize)]
pub struct Canaries {
    pub broca: CanaryResult,
    pub agent_runner: CanaryResult,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Stage {
    Send,
    TurnStart,
    ToolCall,
    Answer,
    Deadline,
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case", tag = "result")]
pub enum CanaryResult {
    Pass {
        elapsed_ms: u64,
    },
    Fail {
        stage: Stage,
        detail: &'static str,
        elapsed_ms: u64,
    },
    Skipped {
        detail: &'static str,
        elapsed_ms: u64,
    },
}
