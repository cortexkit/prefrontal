//! The durable effect-intent data model. Timestamps are epoch millis (i64).

use serde::{Deserialize, Serialize};

/// The lifecycle of one effect intent. The module fsyncs this before acting on the
/// outcome. Transitions out of `SentPending` are compare-and-set (status + epoch),
/// so a late outcome from a superseded connection epoch loses.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EffectStatus {
    /// Dispatched to the provider; outcome not yet known.
    SentPending,
    /// The host effect ran and succeeded (result_json holds the result).
    Completed,
    /// The request provably never left the module (safe to re-emit).
    NotSent,
    /// The request was sent but the reply was lost; the effect MAY have committed.
    /// Never auto-retried: the module reconciles against host state.
    OutcomeUnknown,
    /// Broca confirmed admission into an existing run. Its terminal accounting, not
    /// delivery reconciliation or an age deadline, determines whether the model saw it.
    WaitingOnRun,
    /// The host rejected the effect cleanly (error_code holds the reason).
    Terminal,
    /// A relaunch/abort/conflict retired this intent.
    Superseded,
}

impl EffectStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            EffectStatus::SentPending => "sent_pending",
            EffectStatus::Completed => "completed",
            EffectStatus::NotSent => "not_sent",
            EffectStatus::OutcomeUnknown => "outcome_unknown",
            EffectStatus::WaitingOnRun => "waiting_on_run",
            EffectStatus::Terminal => "terminal",
            EffectStatus::Superseded => "superseded",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "sent_pending" => Some(EffectStatus::SentPending),
            "completed" => Some(EffectStatus::Completed),
            "not_sent" => Some(EffectStatus::NotSent),
            "outcome_unknown" => Some(EffectStatus::OutcomeUnknown),
            "waiting_on_run" => Some(EffectStatus::WaitingOnRun),
            "terminal" => Some(EffectStatus::Terminal),
            "superseded" => Some(EffectStatus::Superseded),
            _ => None,
        }
    }
}

/// One durable effect intent.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EffectIntent {
    pub effect_id: String,
    pub task_id: Option<String>,
    pub effect_type: String,
    pub target_session: Option<String>,
    pub owner_provider: String,
    pub intent_epoch: i64,
    pub transport: Option<String>,
    pub payload_json: String,
    pub status: EffectStatus,
    pub result_json: Option<String>,
    pub error_code: Option<String>,
    pub error_json: Option<String>,
    pub reconcile_attempts: i64,
    pub next_reconcile_at: Option<i64>,
    pub reconcile_deadline: Option<i64>,
    pub terminal_reason: Option<String>,
    pub created_at: i64,
    pub settled_at: Option<i64>,
}

impl EffectIntent {
    pub fn waiting_run_id(&self) -> Option<String> {
        if self.status != EffectStatus::WaitingOnRun {
            return None;
        }
        serde_json::from_str::<serde_json::Value>(self.result_json.as_deref()?)
            .ok()?
            .get("run_id")?
            .as_str()
            .filter(|id| !id.is_empty())
            .map(str::to_owned)
    }
}

/// Transport of an intent delivered into a Pi session through its Pi plugin registration.
pub const PI_PLUGIN_TRANSPORT: &str = "pi_plugin";

/// Owner prefix of an intent held by a Pi plugin session (`pi-plugin:<session id>`). Such an
/// owner is never a provider-registry row: it names the Pi registration that delivers the intent.
pub const PI_PLUGIN_OWNER_PREFIX: &str = "pi-plugin:";

/// Whether `owner_provider` names a Pi plugin session rather than a registered OpenCode host.
pub fn is_pi_plugin_owner(owner_provider: &str) -> bool {
    owner_provider.starts_with(PI_PLUGIN_OWNER_PREFIX)
}

/// Whether an intent is delivered through a Pi plugin session: its transport is the Pi plugin
/// transport, or a Pi plugin session already owns it. An OpenCode host cannot deliver such an
/// intent: its payload and target session belong to Pi, and the host rejects it outright.
pub fn intent_routes_through_pi_plugin(owner_provider: &str, transport: Option<&str>) -> bool {
    transport == Some(PI_PLUGIN_TRANSPORT) || is_pi_plugin_owner(owner_provider)
}

/// Input to record a new dispatched intent. The module stamps `intent_epoch` from
/// the provider's current connection epoch (read under the dispatch lock) BEFORE
/// inserting, so the value reflects the connection the effect dispatches over.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordIntentInput {
    pub effect_id: String,
    pub task_id: Option<String>,
    pub effect_type: String,
    pub target_session: Option<String>,
    pub owner_provider: String,
    pub intent_epoch: i64,
    pub transport: Option<String>,
    pub payload_json: String,
    pub reconcile_deadline: Option<i64>,
}

/// The terminal/known outcome the module records once it learns an effect's fate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IntentOutcome {
    Completed {
        result_json: String,
    },
    NotSent,
    OutcomeUnknown,
    WaitingOnRun {
        run_id: String,
    },
    Terminal {
        error_code: Option<String>,
        error_json: Option<String>,
    },
}
