//! Basal reports health transitions; core resolves the approved owner and renders
//! the notification rather than trusting vendor-supplied digest prose.
use crate::flow_sinks::SinkError;
use prefrontal_core::wakes::render::sanitize_wake_value;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use prefrontal_core_store::flow_owner_notice::OwnerNoticeTarget;
use prefrontal_core_store::wake_delivery::CreateWakeFireInput;
use prefrontal_core_store::wake_policy::{UrgencyAction, WakeSourceKind};
use prefrontal_core_store::AlfonsoCoreStore;
use serde::Deserialize;
use serde_json::{json, Value};

pub const OP: &str = "flow.owner_notice";
/// Prefrontal reads the kind `undecided`. Automations sends it only to a build
/// that says so, because an older one refuses the whole notice.
pub const UNDECIDED_CAPABILITY: &str = "flow-owner-notice-undecided/v1";

#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum Kind {
    Failing,
    AutoDisabled,
    Recovered,
    /// A run was cut off in a step that changes something outside, and nobody said
    /// in time whether the step took effect. Automations ended that run.
    Undecided,
}
impl Kind {
    fn as_str(&self) -> &'static str {
        match self {
            Self::Failing => "failing",
            Self::AutoDisabled => "auto_disabled",
            Self::Recovered => "recovered",
            Self::Undecided => "undecided",
        }
    }
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum Phase {
    Preamble,
    Script,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum NoticeOwner {
    Agent {
        agent_id: String,
    },
    Operator,
    Local,
    #[serde(other)]
    Unknown,
}

// Nullable fields remain mandatory on the wire so missing and explicit null
// cannot silently acquire different meanings as the protocol evolves.
fn required_nullable<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::deserialize(deserializer)
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    notice_id: String,
    flow_id: String,
    version: i64,
    kind: Kind,
    consecutive_failures: u64,
    #[serde(deserialize_with = "required_nullable")]
    pub error_kind: Option<String>,
    #[serde(deserialize_with = "required_nullable")]
    phase: Option<Phase>,
    #[serde(deserialize_with = "required_nullable")]
    failing_since_ms: Option<i64>,
    run_id: String,
    at_ms: i64,
    owner: Option<NoticeOwner>,
    repeats: Option<bool>,
}

fn refusal(code: &'static str) -> SinkError {
    SinkError {
        code,
        message: code.into(),
        detail: None,
    }
}
fn invalid(field: &str, reason: impl std::fmt::Display) -> SinkError {
    SinkError {
        code: "flow_owner_notice_invalid",
        message: format!("{field}: {reason}"),
        detail: None,
    }
}

impl Request {
    pub fn validate(&self) -> Result<(), SinkError> {
        for (field, value) in [
            ("flow_id", &self.flow_id),
            ("run_id", &self.run_id),
            ("notice_id", &self.notice_id),
        ] {
            if value.is_empty() || value.chars().any(char::is_control) {
                return Err(invalid(
                    field,
                    "must be non-empty without control characters",
                ));
            }
        }
        let prefix = format!("{}:", self.flow_id);
        let suffix = format!(":{}", self.kind.as_str());
        if self
            .notice_id
            .strip_prefix(&prefix)
            .and_then(|id| id.strip_suffix(&suffix))
            .is_none_or(str::is_empty)
        {
            return Err(invalid("notice_id", "must be <flow_id>:<episode>:<kind>"));
        }
        if self.version < 1 {
            return Err(invalid("version", "must be positive"));
        }
        if self.at_ms < 0 || self.failing_since_ms.is_some_and(|time| time < 0) {
            return Err(invalid("at_ms/failing_since_ms", "must not be negative"));
        }
        if self.kind != Kind::Failing && self.phase.is_some() {
            return Err(invalid("phase", "must be null for every kind but failing"));
        }
        if self.error_kind.as_deref().is_some_and(|error| {
            error.is_empty()
                || error.len() > 128
                || !error.bytes().all(|byte| {
                    byte.is_ascii_lowercase() || byte.is_ascii_digit() || b"_.:-".contains(&byte)
                })
        }) {
            return Err(invalid(
                "error_kind",
                "must match [a-z0-9_.:-]+ and fit 128 bytes",
            ));
        }
        Ok(())
    }

    pub fn render(&self) -> String {
        let flow = sanitize_wake_value(&self.flow_id);
        let error = sanitize_wake_value(self.error_kind.as_deref().unwrap_or("unknown"));
        match self.kind {
            Kind::Failing => {
                let since = self
                    .failing_since_ms
                    .map(|time| {
                        chrono::DateTime::from_timestamp_millis(time)
                            .map(|time| time.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
                            .unwrap_or_else(|| format!("{time} ms since Unix epoch"))
                    })
                    .unwrap_or_else(|| "an unknown time".into());
                let since = sanitize_wake_value(&since);
                let failed = match self.consecutive_failures {
                    1 => format!("failed at {since}"),
                    runs => format!("has failed {runs} runs in a row since {since}"),
                };
                let never_started = if self.phase == Some(Phase::Preamble) {
                    "; its script never started"
                } else {
                    ""
                };
                let repeats = match self.repeats {
                    Some(true) => ". It runs again by itself.",
                    Some(false) => ". It doesn't run again by itself, so what it was meant to do hasn't happened. Do that now, or set the automation up again.",
                    None => "",
                };
                format!("{flow} v{} {failed}: {error}{never_started}{repeats}", self.version)
            }
            Kind::AutoDisabled => {
                // Automations pauses a flow by itself for this reason only, so the last
                // run's error says nothing about it.
                format!("{flow} was paused, because it ran far too often. Look for a loop before it's turned on again.")
            }
            Kind::Recovered => format!("{flow} is running again."),
            Kind::Undecided => format!(
                "A step of {flow} was cut off, and nobody answered in time whether it took effect. That run has ended, and the automation goes on with its next run. Check whether the step happened."
            ),
        }
    }
}

/// `path` names how the notice arrived (`bus` or `direct call`). Basal sends
/// each notice both ways; the log line shows which one recorded it first.
pub fn dispatch(
    store: &AlfonsoCoreStore,
    principal: Option<&str>,
    params: Value,
    now: i64,
    path: &'static str,
) -> Result<Value, SinkError> {
    if principal != Some("reserved:basal") {
        return Err(refusal("flow_owner_notice_principal_refused"));
    }
    let request: Request = serde_path_to_error::deserialize(params)
        .map_err(|error| invalid(&error.path().to_string(), error.inner()))?;
    request.validate()?;
    let reported_owner = match &request.owner {
        Some(NoticeOwner::Agent { agent_id }) => Some(agent_id.as_str()),
        Some(NoticeOwner::Operator | NoticeOwner::Local) => return Err(refusal("owner_unknown")),
        Some(NoticeOwner::Unknown) | None => None,
    };
    let owner = match store.flow_owner_notice_target(
        &request.notice_id,
        &request.flow_id,
        request.version,
        reported_owner,
    )? {
        OwnerNoticeTarget::Accepted => {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] flow owner notice {} for {} from {path}: already recorded, this copy changed nothing",
                request.notice_id, request.flow_id
            );
            return Ok(json!({"accepted": true}));
        }
        OwnerNoticeTarget::Refused(code) => return Err(refusal(code)),
        OwnerNoticeTarget::Owner(owner) => owner,
    };
    let agent = store
        .get_agent_row(&owner)
        .map_err(|error| SinkError {
            code: "sink_store_failed",
            message: error.to_string(),
            detail: None,
        })?
        .ok_or_else(|| refusal("owner_unknown"))?;
    let source_key = format!("flow:{}", request.flow_id);
    let policy = crate::wake_external_events::effective_policy_for_agent(
        store,
        &agent,
        WakeSourceKind::Flow,
        &source_key,
    )?;
    let input = CreateWakeFireInput {
        agent_id: owner,
        source_kind: WakeSourceKind::Flow,
        origin_flow_id: Some(request.flow_id.clone()),
        origin_flow_version: Some(request.version),
        claimed_kind: None,
        requested_action: Some(UrgencyAction::Wake),
        action_cap: Some(UrgencyAction::Wake),
        source_key,
        input_key: json!([OP, request.notice_id]).to_string(),
        episode_key: None,
        user_prose: String::new(),
        machine_value: json!({"title":"Flow health", "body":request.render(), "data":{}, "links":[]}),
        delivery_directory: None,
        delivery_action: policy.urgency_action.value.unwrap_or(UrgencyAction::Wake),
        due_at: now,
        created_at: now,
    };
    match store.commit_flow_owner_notice(&request.notice_id, &input, reported_owner, now)? {
        OwnerNoticeTarget::Accepted => {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] flow owner notice {} for {} from {path}: new, recorded for its owner",
                request.notice_id, request.flow_id
            );
            Ok(json!({"accepted": true}))
        }
        OwnerNoticeTarget::Refused(code) => Err(refusal(code)),
        OwnerNoticeTarget::Owner(_) => unreachable!("commit returns an outcome, not a target"),
    }
}
