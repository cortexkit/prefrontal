//! Peer-messaging data model.
//! Timestamps are epoch milliseconds (`i64`); the wire JSON is
//! camelCase with capital-ID fields: sessionID, fromSessionID, claimID, ...

use serde::{Deserialize, Serialize};

/// The harness a session runs on. Identity is (harness, session): peer messaging
/// is OpenCode-to-OpenCode today, but the data model carries the harness from the
/// start so cross-harness addressing (an OC Alfonso messaging a Pi/Codex/Claude
/// Alfonso) is a non-breaking extension: only the DELIVERY adapter (how you wake
/// a given harness) is harness-specific, and that stays plugin-side for now.
pub const DEFAULT_HARNESS: &str = "opencode";

fn default_harness() -> String {
    DEFAULT_HARNESS.to_string()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PeerMessageUrgency {
    High,
    Medium,
    Low,
}

impl PeerMessageUrgency {
    pub fn as_str(self) -> &'static str {
        match self {
            PeerMessageUrgency::High => "high",
            PeerMessageUrgency::Medium => "medium",
            PeerMessageUrgency::Low => "low",
        }
    }

    /// Mirrors the TS `normalizeUrgency`: only "high"/"low" are honored, anything
    /// else (incl. NULL/unknown) is "medium".
    pub fn normalize(value: Option<&str>) -> Self {
        match value {
            Some("high") => PeerMessageUrgency::High,
            Some("low") => PeerMessageUrgency::Low,
            _ => PeerMessageUrgency::Medium,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PeerMessageRecord {
    pub id: String,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub reply_to_pmid: Option<String>,
    #[serde(default, alias = "one_way")]
    pub one_way: bool,
    pub from_name: String,
    #[serde(rename = "fromSessionID")]
    pub from_session_id: String,
    /// Sender's harness: lets the recipient reply across harnesses.
    #[serde(default = "default_harness")]
    pub from_harness: String,
    pub to_name: String,
    #[serde(rename = "toSessionID")]
    pub to_session_id: String,
    /// Recipient's harness: selects the delivery adapter for the wake.
    #[serde(default = "default_harness")]
    pub to_harness: String,
    pub to_directory: String,
    pub body: String,
    pub urgency: PeerMessageUrgency,
    pub created_at: i64,
    #[serde(rename = "claimID", skip_serializing_if = "Option::is_none", default)]
    pub claim_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub claimed_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub delivered_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub read_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub discarded_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub last_error: Option<String>,
    pub attempts: i64,
    /// Present when the row is addressed to this session but stored under a
    /// different recipient project or directory than the caller is reading from.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub scope_mismatch: Option<InboxScopeMismatch>,
}

/// Stored recipient scope on a session-addressed inbox row that drifted from
/// the caller's current project. Session id remains the strong identity, so the
/// row is still readable; this object tells the caller where it was filed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InboxScopeMismatch {
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub stored_project_id: Option<String>,
    pub stored_directory: String,
}

// ── input shapes (one per store method that takes an options object) ─────────

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EnqueueMessageInput {
    /// Optional retry key supplied by the sender. It is never a peer-message id.
    #[serde(
        alias = "id",
        alias = "sendID",
        alias = "send_id",
        skip_serializing_if = "Option::is_none",
        default
    )]
    pub send_id: Option<String>,
    /// Durable parent message link for replies, independent of read receipts.
    #[serde(
        alias = "reply_to_pmid",
        skip_serializing_if = "Option::is_none",
        default
    )]
    pub reply_to_pmid: Option<String>,
    #[serde(default, alias = "one_way")]
    pub one_way: bool,
    pub from_name: String,
    #[serde(rename = "fromSessionID")]
    pub from_session_id: String,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub from_harness: Option<String>,
    pub to_name: String,
    #[serde(rename = "toSessionID")]
    pub to_session_id: String,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub to_harness: Option<String>,
    pub to_directory: String,
    pub body: String,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub urgency: Option<PeerMessageUrgency>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub created_at: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ListInboxInput {
    #[serde(rename = "toSessionID")]
    pub to_session_id: String,
    #[serde(default)]
    pub to_directory: String,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub limit: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub offset: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InboxScopeDiagnostic {
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub project_id: Option<String>,
    pub directory: String,
    pub count: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ListInboxResult {
    pub messages: Vec<PeerMessageRecord>,
    pub other_scope_count: i64,
    #[serde(default)]
    pub other_scopes: Vec<InboxScopeDiagnostic>,
}
