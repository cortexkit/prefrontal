//! Wake-plan schema: the inspectable artifact the wake-author lane produces
//! and `wake.create` commits.
//!
//! A plan crosses the seam between authoring and execution. Both the author
//! and the commit op run [`WakePlan::validate`] before accepting it.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// Which authoring outcome the plan describes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum WakePlanKind {
    /// A new local timer: commits a policy row and a schedule row.
    Schedule,
    /// Reuse of an already-registered watch: commits (upserts) the policy row
    /// only, so authoring never duplicates the watch it means to reuse.
    ExistingWatch,
}

impl WakePlanKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Schedule => "schedule",
            Self::ExistingWatch => "existing_watch",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum WakePlanScopeKind {
    Global,
    Workspace,
    Project,
    Agent,
}

impl WakePlanScopeKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Global => "global",
            Self::Workspace => "workspace",
            Self::Project => "project",
            Self::Agent => "agent",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum WakePlanSourceKind {
    Schedule,
    ExternalEvent,
}

impl WakePlanSourceKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Schedule => "schedule",
            Self::ExternalEvent => "external_event",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum WakePlanUrgencyAction {
    Wake,
    Piggyback,
    Silent,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum WakePlanWhenKind {
    Cron,
    Interval,
    Instant,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum WakePlanPayloadKind {
    WakePrompt,
    MintWork,
}

/// The policy half of a plan, in the wake-policy row vocabulary (the
/// `wake.policy_set` fields). Scope is optional on purpose: agent-authored
/// plans leave it absent and the commit op stamps `agent:<self>` from the
/// caller's transport identity; primary plans declare the scope they mean and
/// the commit op validates it. A plan that declares a scope its author may
/// not write is refused at commit.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WakePlanPolicyRow {
    pub scope_kind: Option<WakePlanScopeKind>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope_key: Option<String>,
    pub source_kind: WakePlanSourceKind,
    #[serde(default)]
    pub source_key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub urgency_action: Option<WakePlanUrgencyAction>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_interval_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coalesce_window_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub debounce_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub debounce_cap_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quiet_start_local: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quiet_end_local: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quiet_zone: Option<String>,
    #[serde(default)]
    pub break_through: bool,
}

/// The schedule half of a plan, in the wake-schedule row vocabulary (the
/// `wake.schedule_set` fields). Scope is not carried here; the commit op
/// stamps the policy scope onto the schedule row so the two rows can never
/// disagree about where they live.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WakePlanSchedule {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tz: Option<String>,
    pub when_kind: WakePlanWhenKind,
    pub when_expr: String,
    pub payload_kind: WakePlanPayloadKind,
    pub payload: Map<String, Value>,
    #[serde(default)]
    pub mint_work_allowed: bool,
    #[serde(default)]
    pub one_shot: bool,
}

/// The authoring artifact: prose intent in, a committable plan out. See
/// [`WakePlan::validate`] for the consistency rules both the lane and the
/// commit op enforce.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WakePlan {
    /// The user/agent ask, verbatim. Kept so the commit preview and later
    /// audits can show what the plan answers to.
    pub intent_prose: String,
    pub plan_kind: WakePlanKind,
    pub policy_row: WakePlanPolicyRow,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schedule: Option<WakePlanSchedule>,
    /// One plain-language sentence shown to the caller as the commit preview.
    pub explanation: String,
}

/// Why a plan failed validation. The messages are wire-visible: the commit op
/// and the lane surface them verbatim, so they read as instructions, not
/// internals.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WakePlanValidationError {
    pub message: String,
}

impl std::fmt::Display for WakePlanValidationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for WakePlanValidationError {}

fn invalid(message: impl Into<String>) -> WakePlanValidationError {
    WakePlanValidationError {
        message: message.into(),
    }
}

impl WakePlan {
    /// Consistency rules for one plan, independent of who commits it. The
    /// lane runs this before returning a plan (invalid plans retry) and the
    /// commit op runs it again before writing anything (a plan is never
    /// trusted because it parsed).
    pub fn validate(&self) -> Result<(), WakePlanValidationError> {
        if self.intent_prose.trim().is_empty() {
            return Err(invalid("intent_prose must carry the original ask"));
        }
        if self.explanation.trim().is_empty() {
            return Err(invalid("explanation must carry one preview sentence"));
        }
        self.validate_scope_shape()?;
        self.validate_policy_durations()?;
        match self.plan_kind {
            WakePlanKind::Schedule => self.validate_schedule_plan(),
            WakePlanKind::ExistingWatch => self.validate_existing_watch_plan(),
        }
    }

    /// A declared scope must be shaped like the scope it names: global rows
    /// carry no key, every other scope names one.
    /// The author prompt promises non-negative millisecond durations and the
    /// store refuses a negative one at commit; without this arm the author
    /// returned a negative plan as valid, skipping its correction retry, and the
    /// operator only learned of it when confirmation was refused.
    fn validate_policy_durations(&self) -> Result<(), WakePlanValidationError> {
        let row = &self.policy_row;
        for (field, value) in [
            ("min_interval_ms", row.min_interval_ms),
            ("coalesce_window_ms", row.coalesce_window_ms),
            ("debounce_ms", row.debounce_ms),
            ("debounce_cap_ms", row.debounce_cap_ms),
        ] {
            if value.is_some_and(|value| value < 0) {
                return Err(invalid(format!(
                    "policy_row.{field} must be zero or positive milliseconds"
                )));
            }
        }
        Ok(())
    }

    fn validate_scope_shape(&self) -> Result<(), WakePlanValidationError> {
        let Some(kind) = self.policy_row.scope_kind else {
            if self.policy_row.scope_key.is_some() {
                return Err(invalid(
                    "policy_row.scope_key requires policy_row.scope_kind",
                ));
            }
            return Ok(());
        };
        let key = self.policy_row.scope_key.as_deref().unwrap_or("");
        if kind == WakePlanScopeKind::Global {
            if !key.is_empty() {
                return Err(invalid(
                    "policy_row.scope_key must be empty for scope_kind 'global'",
                ));
            }
        } else if key.is_empty() {
            return Err(invalid(format!(
                "policy_row.scope_key is required for scope_kind '{}'",
                kind.as_str()
            )));
        }
        Ok(())
    }

    fn validate_schedule_plan(&self) -> Result<(), WakePlanValidationError> {
        if self.schedule.is_none() {
            return Err(invalid("schedule plans must carry a schedule"));
        }
        if self.policy_row.source_kind != WakePlanSourceKind::Schedule {
            return Err(invalid(
                "schedule plans must key their policy row to source_kind 'schedule'",
            ));
        }
        if !self.policy_row.source_key.is_empty() {
            return Err(invalid(
                "schedule plans must leave policy_row.source_key empty; the policy row is the schedule source default",
            ));
        }
        let schedule = self.schedule.as_ref().expect("checked above");
        if schedule.when_expr.trim().is_empty() {
            return Err(invalid("schedule.when_expr must not be empty"));
        }
        Ok(())
    }

    fn validate_existing_watch_plan(&self) -> Result<(), WakePlanValidationError> {
        if self.schedule.is_some() {
            return Err(invalid(
                "existing-watch plans reuse a watch and cannot carry a schedule",
            ));
        }
        if self.policy_row.source_key.is_empty() {
            return Err(invalid(
                "existing-watch plans must key their policy row to the watch they reuse",
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn policy_durations_refuse_negatives_where_the_author_prompt_promises_them() {
        // The store refuses a negative duration at commit; the author's own
        // validator must refuse it first, or the correction retry never runs and
        // the operator sees the refusal at confirmation instead.
        let base = json!({
            "intent_prose": "wake me at nine",
            "plan_kind": "schedule",
            "explanation": "I will wake you at nine every day.",
            "schedule": {
                "when_kind": "cron",
                "when_expr": "0 9 * * *",
                "payload_kind": "wake_prompt",
                "payload": { "prompt": "morning" },
            },
        });
        for field in [
            "min_interval_ms",
            "coalesce_window_ms",
            "debounce_ms",
            "debounce_cap_ms",
        ] {
            let mut negative = base.clone();
            negative["policy_row"] = json!({ "source_kind": "schedule", field: -1 });
            let plan: WakePlan = serde_json::from_value(negative).unwrap();
            let error = plan
                .validate()
                .expect_err("a negative duration is refused by the author");
            assert!(error.message.contains(field), "{}", error.message);

            let mut zero = base.clone();
            zero["policy_row"] = json!({ "source_kind": "schedule", field: 0 });
            let plan: WakePlan = serde_json::from_value(zero).unwrap();
            plan.validate().expect("zero is a valid duration");
        }
    }

    #[test]
    fn plan_kind_consistency_rules_hold() {
        // A schedule plan must carry its schedule.
        let mut plan_value = json!({
            "intent_prose": "wake me at nine",
            "plan_kind": "schedule",
            "policy_row": { "source_kind": "schedule" },
            "explanation": "I will wake you at nine every day.",
        });
        let plan: WakePlan = serde_json::from_value(plan_value.clone()).unwrap();
        assert!(plan.validate().is_err(), "schedule plan without schedule");
        plan_value["schedule"] = json!({
            "when_kind": "cron",
            "when_expr": "0 9 * * *",
            "payload_kind": "wake_prompt",
            "payload": { "prompt": "morning" },
        });
        let plan: WakePlan = serde_json::from_value(plan_value).unwrap();
        plan.validate()
            .expect("schedule plan with schedule validates");

        // An existing-watch plan must name the watch it reuses.
        let plan_value = json!({
            "intent_prose": "reuse the codexbar watch",
            "plan_kind": "existing_watch",
            "policy_row": { "source_kind": "external_event", "source_key": "sub_1" },
            "explanation": "I will reuse the existing watch.",
        });
        let plan: WakePlan = serde_json::from_value(plan_value).unwrap();
        plan.validate().expect("existing watch validates");
    }

    #[test]
    fn plan_scope_shape_rules_hold() {
        let mut plan_value = json!({
            "intent_prose": "reuse the watch",
            "plan_kind": "existing_watch",
            "policy_row": { "source_kind": "external_event", "source_key": "sub_1" },
            "explanation": "I will reuse the watch.",
        });
        plan_value["policy_row"]["scope_kind"] = json!("global");
        plan_value["policy_row"]["scope_key"] = json!("project-1");
        let plan: WakePlan = serde_json::from_value(plan_value).unwrap();
        assert!(plan.validate().is_err(), "global scope cannot carry a key");
    }
}
