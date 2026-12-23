//! The review reply a comment-check session returns.

use serde::{Deserialize, Serialize};

/// One flagged comment or prose line.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Flag {
    pub path: String,
    pub line: usize,
    pub quote: String,
    pub reason: String,
    #[serde(default)]
    pub suggestion: String,
}

/// A session's review reply. Clear comments get no entry: the reply lists only
/// flagged ones, and core decides which files count as reviewed from what it
/// delivered to the session.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize, Serialize)]
pub struct ReviewReply {
    #[serde(default)]
    pub flags: Vec<Flag>,
    #[serde(default)]
    pub notes: Vec<String>,
}
