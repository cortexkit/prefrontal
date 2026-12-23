use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
};

use serde::{Deserialize, Serialize};

use crate::sidekick::lanes::{review::PinnedRevision, Task, TaskResult};

/// Admission-time inputs for commit reviews, keyed by one-based task position.
pub(crate) type ReviewInputs = BTreeMap<usize, ReviewInput>;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum ReviewInput {
    Pinned {
        root: PathBuf,
        revision: PinnedRevision,
    },
    Unresolved(String),
    RootRefusal(String),
    Failed(String),
}

impl ReviewInput {
    pub(crate) fn revision(&self, binding: &Path) -> Result<PinnedRevision, TaskResult> {
        match self {
            Self::Pinned { root, revision } if root.as_path() == binding => Ok(revision.clone()),
            Self::Pinned { .. } => Err(TaskResult::refused(
                "root_not_admitted",
                "The review's checkout changed after its revisions were pinned. Send the review again.",
            )),
            Self::Unresolved(error) => Err(TaskResult::refused(
                "review_target_unresolved",
                format!("revision: {error}"),
            )),
            Self::RootRefusal(text) => Err(TaskResult {
                text: text.clone(),
                answered: false,
                timed_out: false,
                report: Default::default(),
            }),
            Self::Failed(error) => Err(TaskResult::failed("review_capture_failed", error)),
        }
    }
}

#[derive(Deserialize)]
struct RecoveryRequest {
    tasks: Vec<Task>,
    reviews: ReviewInputs,
}

/// Keep the caller's task text for status and titles; only recovery needs the pins.
pub(super) fn encode_recovery(tasks: &[Task], original: &str, reviews: &ReviewInputs) -> String {
    if reviews.is_empty() {
        original.to_owned()
    } else {
        serde_json::json!({"tasks": tasks, "reviews": reviews}).to_string()
    }
}

pub(crate) fn decode_recovery(raw: &str) -> Option<(Vec<Task>, ReviewInputs)> {
    let (tasks, reviews) = match serde_json::from_str::<RecoveryRequest>(raw) {
        Ok(RecoveryRequest { tasks, reviews }) => (tasks, reviews),
        Err(_) => (
            serde_json::from_str::<Vec<Task>>(raw).ok()?,
            ReviewInputs::new(),
        ),
    };
    (!tasks.is_empty()).then_some((tasks, reviews))
}
