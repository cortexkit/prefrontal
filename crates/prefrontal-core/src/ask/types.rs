//! Unified escalation primitive. One durable record subsumes BOTH:
//!  - parent-ask: a subagent (mason) blocking on a clarification from its parent.
//!  - user-ask: the primary head escalating a structured decision to the human,
//!    non-blocking (parked, surfaced externally by the CK app).
//!
//! Timestamps are epoch ms (`i64`).

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AskRecipientKind {
    ParentSession,
    User,
    Supervisor,
}

impl AskRecipientKind {
    pub fn as_str(self) -> &'static str {
        match self {
            AskRecipientKind::ParentSession => "parent_session",
            AskRecipientKind::User => "user",
            AskRecipientKind::Supervisor => "supervisor",
        }
    }
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "parent_session" => Some(AskRecipientKind::ParentSession),
            "user" => Some(AskRecipientKind::User),
            "supervisor" => Some(AskRecipientKind::Supervisor),
            _ => None,
        }
    }

    pub fn is_head_ask(self) -> bool {
        matches!(self, Self::User | Self::Supervisor)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AskPurpose {
    General,
    CampaignApproval,
    ProviderConsent,
    ToolPermission,
    HireDecision,
    /// Core's notice to the installing head that a flow self-install was
    /// approved by policy. It is never an ask row (the `ask_requests.purpose`
    /// CHECK constraint and `ask.record` both refuse it); it exists so the
    /// ask-shaped wake record that carries that notice to a session without a
    /// plugin route decodes.
    FlowInstallPolicy,
}

impl Default for AskPurpose {
    fn default() -> Self {
        Self::General
    }
}

impl AskPurpose {
    pub fn as_str(self) -> &'static str {
        match self {
            AskPurpose::General => "general",
            AskPurpose::CampaignApproval => "campaign_approval",
            AskPurpose::ProviderConsent => "provider_consent",
            AskPurpose::ToolPermission => "tool_permission",
            AskPurpose::HireDecision => "hire_decision",
            AskPurpose::FlowInstallPolicy => "flow_install_policy",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "general" => Some(AskPurpose::General),
            "campaign_approval" => Some(AskPurpose::CampaignApproval),
            "provider_consent" => Some(AskPurpose::ProviderConsent),
            "tool_permission" => Some(AskPurpose::ToolPermission),
            "hire_decision" => Some(AskPurpose::HireDecision),
            "flow_install_policy" => Some(AskPurpose::FlowInstallPolicy),
            _ => None,
        }
    }
}

/// How the answer is shaped: drives the external picker; free_form is the default.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AskAnswerKind {
    Single,
    Multi,
    FreeForm,
    Confirm,
}

impl AskAnswerKind {
    pub fn as_str(self) -> &'static str {
        match self {
            AskAnswerKind::Single => "single",
            AskAnswerKind::Multi => "multi",
            AskAnswerKind::FreeForm => "free_form",
            AskAnswerKind::Confirm => "confirm",
        }
    }
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "single" => Some(AskAnswerKind::Single),
            "multi" => Some(AskAnswerKind::Multi),
            "free_form" => Some(AskAnswerKind::FreeForm),
            "confirm" => Some(AskAnswerKind::Confirm),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AskUrgency {
    Low,
    Normal,
    High,
}

impl AskUrgency {
    pub fn as_str(self) -> &'static str {
        match self {
            AskUrgency::Low => "low",
            AskUrgency::Normal => "normal",
            AskUrgency::High => "high",
        }
    }
    /// Unknown/missing -> normal (the column default).
    pub fn parse_or_normal(s: Option<&str>) -> Self {
        match s {
            Some("low") => AskUrgency::Low,
            Some("high") => AskUrgency::High,
            _ => AskUrgency::Normal,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AskOption {
    pub label: String,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub description: Option<String>,
    /// The cost/consequence of choosing this option.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub tradeoff: Option<String>,
    /// Hint that this is the asker's recommended choice.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub recommended: Option<bool>,
}

/// The computed silence policy (the system computes it; the asker never sets it).
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AskSilencePolicy {
    /// "fyi" | "veto_window" | "block".
    pub mode: SilencePolicyMode,
    /// Epoch ms to proceed on the default (veto_window only).
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub wait_until: Option<i64>,
    /// Effective autonomy after reversibility collapse: for audit/explanation.
    pub effective_autonomy: f64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SilencePolicyMode {
    Fyi,
    VetoWindow,
    Block,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AskRequest {
    #[serde(rename = "requestID")]
    pub request_id: String,
    pub purpose: AskPurpose,
    pub recipient_kind: AskRecipientKind,
    #[serde(rename = "askerSessionID")]
    pub asker_session_id: String,
    #[serde(rename = "taskID", skip_serializing_if = "Option::is_none", default)]
    pub task_id: Option<String>,
    #[serde(
        rename = "parentSessionID",
        skip_serializing_if = "Option::is_none",
        default
    )]
    pub parent_session_id: Option<String>,
    #[serde(
        rename = "ownerInstanceID",
        skip_serializing_if = "Option::is_none",
        default
    )]
    pub owner_instance_id: Option<String>,
    pub question: String,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub context: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub why_it_matters: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub reversibility: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub scope: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub material_damage: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub refs: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub default_decision: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub silence_policy: Option<AskSilencePolicy>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub options: Option<Vec<AskOption>>,
    pub answer_kind: AskAnswerKind,
    pub urgency: AskUrgency,
    /// Parent-asks block the asking session; user-asks do not.
    pub blocking: bool,
    pub asked_at: i64,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub answered_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub consumed_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub canceled_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub auto_proceeded_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub answer: Option<String>,
    /// The session that supplied the answer, when the answering surface identified
    /// itself (the work(prompt) answer leg stamps its session; the phone does not).
    #[serde(
        rename = "answeredBy",
        skip_serializing_if = "Option::is_none",
        default
    )]
    pub answered_by: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub renudge_attempts: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub last_renudged_at: Option<i64>,
}

/// Input for `record` (creation). Mirrors the TS record() options object.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RecordAskInput {
    #[serde(rename = "requestID", skip_serializing_if = "Option::is_none", default)]
    pub request_id: Option<String>,
    pub recipient_kind: AskRecipientKind,
    #[serde(rename = "askerSessionID")]
    pub asker_session_id: String,
    #[serde(rename = "taskID", skip_serializing_if = "Option::is_none", default)]
    pub task_id: Option<String>,
    #[serde(
        rename = "parentSessionID",
        skip_serializing_if = "Option::is_none",
        default
    )]
    pub parent_session_id: Option<String>,
    #[serde(
        rename = "ownerInstanceID",
        skip_serializing_if = "Option::is_none",
        default
    )]
    pub owner_instance_id: Option<String>,
    pub question: String,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub context: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub why_it_matters: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub reversibility: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub scope: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub material_damage: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub refs: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub default_decision: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub silence_policy: Option<AskSilencePolicy>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub options: Option<Vec<AskOption>>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub answer_kind: Option<AskAnswerKind>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub urgency: Option<AskUrgency>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub blocking: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub asked_at: Option<i64>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RecordCampaignApprovalAskInput {
    pub request_id: String,
    pub campaign_id: String,
    pub question: String,
    pub context: String,
    pub refs: Vec<String>,
    pub asked_at: i64,
}

/// Result of `persist_answer`: the CAS-guarded answer write.
#[derive(Debug, Clone, PartialEq)]
pub enum PersistAnswerResult {
    Ok {
        request: AskRequest,
        already_answered: bool,
    },
    NotFound,
    Canceled(AskRequest),
    Conflict(AskRequest),
    /// The answer names an option that an in-place update of the still-open ask
    /// removed. The answerer was looking at an earlier revision; the choice it
    /// made no longer exists, so it is refused by name rather than recorded.
    OptionRemoved {
        request: AskRequest,
        option: String,
    },
}

/// Result of `resolve_user_ask`.
#[derive(Debug, Clone, PartialEq)]
pub enum ResolveUserAskResult {
    Ok(AskRequest),
    NotFound,
    NotUserAsk(AskRequest),
    /// The caller named a revision the open question no longer has; nothing
    /// changed. Carries the current question.
    RevisionConflict(AskRequest),
    AlreadyAnswered(AskRequest),
    AlreadyResolved,
    KeptByUser,
}
