use std::collections::BTreeMap;

use prefrontal_core::manager::canonical::CanonicalPart;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{LlmRunnerReadPagePart, ReadHostFrame};

impl From<CanonicalPart> for LlmRunnerReadPagePart {
    fn from(part: CanonicalPart) -> Self {
        Self::Canonical(part)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct LlmRunnerReadPageMessage {
    pub ordinal: u64,
    pub mid: Option<String>,
    pub role: String,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub notice: bool,
    pub parts: Vec<LlmRunnerReadPagePart>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub host_frame: Option<(usize, ReadHostFrame)>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub host_frames: Option<Vec<(usize, ReadHostFrame)>>,
    /// Broca's `tool_call_id` for tool-call and tool-result parts that carried one,
    /// keyed by index into `parts`. Calls and their results live in separate
    /// messages (an assistant turn, then a `tool` turn). Page renderers retain this
    /// index alongside the canonical parts to pair results without guessing by position.
    pub tool_call_ids: BTreeMap<usize, String>,
    pub created_at_ms: Option<i64>,
    pub completed_at_ms: Option<i64>,
    #[serde(skip)]
    pub delivery_origin: ReadDeliveryOrigin,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
pub struct ReadDeliveryOrigin {
    #[serde(default)]
    pub(super) send_id: Value,
    #[serde(default)]
    run: Value,
    #[serde(default, rename = "created_at")]
    pub(super) accepted_at_ms: Value,
    #[serde(default)]
    notices: Value,
}

impl ReadDeliveryOrigin {
    pub fn send_id(&self) -> Option<&str> {
        self.send_id.as_str()
    }

    pub fn run_id(&self) -> Option<&str> {
        self.run["run_id"].as_str()
    }

    pub fn accepted_at_ms(&self) -> Option<i64> {
        self.accepted_at_ms.as_i64()
    }

    pub fn carried_notice_send_ids(&self) -> impl Iterator<Item = &str> {
        self.notices
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|notice| notice["send_id"].as_str())
    }
}
