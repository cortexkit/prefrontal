//! Small run-state types shared with the worker liveness and recovery code.

use super::LlmRunnerRunState;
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

impl LlmRunnerRunState {
    /// The queued send that `run_id` delivers, if any. A recorded cause decides:
    /// a run started by the host or by another send leaves the queue alone,
    /// however often it is observed. Without a cause (older runners name none)
    /// the only queued send is taken to be the one that started the run.
    pub(super) fn queued_send_started_by(&self, run_id: &str) -> Option<String> {
        let send_id = match self.run_cause(run_id) {
            Some(LlmRunnerRunCause::Host) => return None,
            Some(
                LlmRunnerRunCause::Core { send_id } | LlmRunnerRunCause::OtherSender { send_id },
            ) => {
                // A replayed send can be queued under its original ID as well.
                // Reading that send's status settles both; taking only one here
                // would leave the other queued for good.
                let original = self.effect_for_admission(send_id);
                let queued = |id: &str| self.queued_send_ids.iter().any(|queued| queued == id);
                if !queued(send_id) || (original != send_id && queued(original)) {
                    return None;
                }
                send_id
            }
            None => match self.queued_send_ids.as_slice() {
                [only] => only,
                _ => return None,
            },
        };
        (!self.unknown_send_ids.contains(send_id) && !self.admission_refused(send_id))
            .then(|| send_id.clone())
    }
}
