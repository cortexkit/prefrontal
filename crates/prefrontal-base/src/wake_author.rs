//! The wake-author sidekick lane: prose intent in, one validated
//! [`WakePlan`] out.
//!
//! The lane AUTHORS only. It reads the caller's existing wake rows so it can
//! reuse instead of duplicate, asks one model call to produce a plan, and
//! validates the reply against the plan schema. It never registers anything,
//! never holds credentials, and never executes the plan: committing is the
//! caller's next step (`wake.create`), and registration is parked there for
//! the registration surface. An invalid reply is retried once with a
//! correction notice; after the second invalid reply the lane fails with a
//! typed error — a silent default plan would commit wakes nobody asked for.

use prefrontal_core::wake_plan::WakePlan;
use prefrontal_core_store::wake_policy::{WakePolicyRow, WakeScheduleRow};

use crate::persona::role::RoleMaterial;
use crate::provider::role_send::{assemble_role_prompt, DynamicMessage};

pub const WAKE_AUTHOR_PROMPT_VERSION: &str = "v3";

/// One author's rules, stamped from the caller identity: who is authoring and
/// what the commit path will enforce for them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WakeAuthorKind {
    /// A live registry agent: scope is stamped to its own agent row, schedules
    /// are one-shots, and cron / mint-work grants stay user-authored.
    Agent,
    /// A primary board session: any scope, but the plan must declare which.
    Primary,
}

/// The author line the prompt carries. The agent id / session are transport
/// identity, so the model hears the same name the commit op will enforce.
pub fn author_section(kind: WakeAuthorKind, identity: &str) -> String {
    match kind {
        WakeAuthorKind::Agent => format!(
            "AUTHOR\nThe author is agent {identity}. The commit stamps the policy scope to agent:{identity}: set scope_kind and scope_key to null. Schedules must set one_shot=true, never use when_kind cron, and never set mint_work_allowed. Registration is only possible if the agent is project-bound."
        ),
        WakeAuthorKind::Primary => format!(
            "AUTHOR\nThe author is primary operator session {identity}. Declare policy_row.scope_kind and policy_row.scope_key explicitly: global (no key), workspace:<id>, project:<id>, or agent:<id>."
        ),
    }
}

/// Compact, stable lines for the caller's existing wake rows: the lane reuses
/// instead of duplicating, so its prompt must show what already exists.
pub fn format_inventory(schedules: &[WakeScheduleRow], policies: &[WakePolicyRow]) -> String {
    let mut lines = Vec::new();
    for row in schedules {
        lines.push(format!(
            "SCHEDULE {} scope={}:{} when={}:\"{}\" tz={} payload={} one_shot={}",
            row.schedule_id,
            row.scope_kind.as_str(),
            row.scope_key,
            row.when_kind.as_str(),
            row.when_expr,
            row.tz.as_deref().unwrap_or("host-local"),
            row.payload_kind.as_str(),
            row.one_shot,
        ));
    }
    for row in policies {
        let urgency = row
            .urgency_action
            .map(|action| action.as_str().to_string())
            .unwrap_or_else(|| "inherit".to_string());
        let min_interval = row
            .min_interval_ms
            .map(|value| value.to_string())
            .unwrap_or_else(|| "inherit".to_string());
        let debounce = row
            .debounce_ms
            .map(|value| value.to_string())
            .unwrap_or_else(|| "inherit".to_string());
        let debounce_cap = row
            .debounce_cap_ms
            .map(|value| value.to_string())
            .unwrap_or_else(|| "inherit".to_string());
        let break_through = row
            .break_through
            .map(|value| value.to_string())
            .unwrap_or_else(|| "inherit".to_string());
        lines.push(format!(
            "POLICY {} scope={}:{} source={}:\"{}\" urgency={} min_interval_ms={} debounce_ms={} debounce_cap_ms={} break_through={}",
            row.policy_id,
            row.scope_kind.as_str(),
            row.scope_key,
            row.source_kind.as_str(),
            row.source_key,
            urgency,
            min_interval,
            debounce,
            debounce_cap,
            break_through,
        ));
    }
    if lines.is_empty() {
        "(none)".to_string()
    } else {
        lines.join("\n")
    }
}

/// Build the exact prompt for one wake-author attempt from fixed role material
/// and per-call state.
pub fn build_wake_author_prompt(
    material: &RoleMaterial,
    prose: &str,
    inventory: &str,
    author: &str,
    retry: bool,
) -> String {
    build_wake_author_prompt_with_issue(
        material,
        prose,
        inventory,
        author,
        if retry { Some("") } else { None },
    )
}

/// Assemble a retry leg whose dynamic message carries the decoder's exact
/// validation issue while the resolved fixed prefix remains unchanged.
pub fn build_wake_author_prompt_with_issue(
    material: &RoleMaterial,
    prose: &str,
    inventory: &str,
    author: &str,
    retry_issue: Option<&str>,
) -> String {
    let mut parts = vec![
        format!("CURRENT INVENTORY (existing rows for this author; reuse instead of duplicating)\n{inventory}"),
        author.to_string(),
    ];
    if let Some(issue) = retry_issue {
        let detail = if issue.trim().is_empty() {
            String::new()
        } else {
            format!(" The validator rejected it with: {issue}. Fix exactly that.")
        };
        parts.push(format!(
            "Your previous response was invalid.{detail} Return only the one WAKE PLAN JSON object now."
        ));
    }
    parts.push(format!("ASK:\n{prose}"));
    assemble_role_prompt(material, DynamicMessage::new(parts.join("\n\n")))
}

/// Strip one optional code fence, the way the classifier parser does: models
/// wrap JSON in fences even when told not to, and the content inside is still
/// the reply.
fn strip_fence(value: &str) -> &str {
    let trimmed = value.trim();
    let without_opening = if let Some(rest) = trimmed.strip_prefix("```") {
        let rest = rest
            .get(..4)
            .filter(|language| language.eq_ignore_ascii_case("json"))
            .map_or(rest, |_| &rest[4..]);
        rest.trim_start()
    } else {
        trimmed
    };
    without_opening
        .strip_suffix("```")
        .unwrap_or(without_opening)
        .trim()
}

/// Parse and validate one model reply into a committable plan. Any failure —
/// JSON, schema, or plan consistency — is an `Err` the retry ladder consumes.
pub fn parse_wake_author_response(value: &str) -> Result<WakePlan, String> {
    let reply: serde_json::Value =
        serde_json::from_str(strip_fence(value)).map_err(|error| format!("plan JSON: {error}"))?;
    let plan: WakePlan = serde_json::from_value(plan_from_closed_reply(reply)?)
        .map_err(|error| format!("plan JSON: {error}"))?;
    plan.validate()
        .map_err(|error| format!("plan invalid: {error}"))?;
    Ok(plan)
}

/// Expand grouped scope and quiet-window fields from the closed provider schema
/// into the plan's row vocabulary. Drop null schedule payload fields, which the
/// provider requires but the plan's open payload map does not need.
fn plan_from_closed_reply(mut reply: serde_json::Value) -> Result<serde_json::Value, String> {
    use serde_json::Value;
    if let Some(Value::Object(policy)) = reply.pointer_mut("/policy_row") {
        if let Some(scope) = policy.remove("scope") {
            let (kind, key) = match scope {
                Value::Null => (Value::Null, Value::Null),
                Value::Object(mut fields) if fields.len() == 2 => (
                    fields
                        .remove("kind")
                        .ok_or_else(|| "policy_row.scope is missing kind".to_string())?,
                    fields
                        .remove("key")
                        .ok_or_else(|| "policy_row.scope is missing key".to_string())?,
                ),
                _ => return Err("policy_row.scope must be null or a {kind, key} object".into()),
            };
            policy.insert("scope_kind".into(), kind);
            policy.insert("scope_key".into(), key);
        }
        if let Some(quiet_window) = policy.remove("quiet_window") {
            let fields = match quiet_window {
                Value::Null => vec![Value::Null, Value::Null, Value::Null],
                Value::Object(mut fields) if fields.len() == 3 => ["start", "end", "zone"]
                    .into_iter()
                    .map(|field| {
                        fields
                            .remove(field)
                            .ok_or_else(|| format!("policy_row.quiet_window is missing {field}"))
                    })
                    .collect::<Result<Vec<_>, _>>()?,
                _ => {
                    return Err(
                        "policy_row.quiet_window must be null or a {start, end, zone} object"
                            .into(),
                    )
                }
            };
            for (field, value) in ["quiet_start_local", "quiet_end_local", "quiet_zone"]
                .into_iter()
                .zip(fields)
            {
                policy.insert(field.into(), value);
            }
        }
    }
    if let Some(Value::Object(payload)) = reply.pointer_mut("/schedule/payload") {
        payload.retain(|_, value| !value.is_null());
    }
    Ok(reply)
}

/// Close the plan's open schedule payload map for strict providers and group
/// related nullable policy fields. [`plan_from_closed_reply`] expands the groups
/// back into the plan's row vocabulary.
fn wake_plan_schema() -> serde_json::Value {
    use serde_json::json;
    let closed = |properties: serde_json::Value| {
        let required: Vec<String> = properties
            .as_object()
            .expect("properties is an object")
            .keys()
            .cloned()
            .collect();
        json!({
            "type": "object",
            "properties": properties,
            "required": required,
            "additionalProperties": false,
        })
    };
    let mut schema = crate::structured_output::schema_for::<WakePlan>();
    for (pointer, replacement) in [(
        "/$defs/WakePlanSchedule/properties/payload",
        closed(json!({
            "prompt": {"type": "string"},
            "title": {"type": ["string", "null"]},
        })),
    )] {
        *schema
            .pointer_mut(pointer)
            .unwrap_or_else(|| panic!("the generated WakePlan schema has no {pointer}")) =
            replacement;
    }
    let required = {
        let properties = schema
            .pointer_mut("/$defs/WakePlanPolicyRow/properties")
            .and_then(serde_json::Value::as_object_mut)
            .expect("WakePlanPolicyRow has properties");
        for field in [
            "scope_kind",
            "scope_key",
            "quiet_start_local",
            "quiet_end_local",
            "quiet_zone",
        ] {
            properties.remove(field);
        }
        properties.insert(
            "scope".into(),
            json!({"anyOf": [
                closed(json!({
                    "kind": {"$ref": "#/$defs/WakePlanScopeKind"},
                    "key": {"type": "string"},
                })),
                {"type": "null"},
            ]}),
        );
        properties.insert(
            "quiet_window".into(),
            json!({"anyOf": [
                closed(json!({
                    "start": {"type": "string"},
                    "end": {"type": "string"},
                    "zone": {"type": "string"},
                })),
                {"type": "null"},
            ]}),
        );
        properties
            .keys()
            .cloned()
            .map(serde_json::Value::String)
            .collect::<Vec<_>>()
    };
    *schema
        .pointer_mut("/$defs/WakePlanPolicyRow/required")
        .expect("WakePlanPolicyRow has required properties") = json!(required);
    schema
}

fn wake_plan_reply_parses(reply: &str) -> bool {
    parse_wake_author_response(reply).is_ok()
}

/// The wake author's one-shot JSON contract: one [`WakePlan`]. The schema carries the plan's
/// shape; [`WakePlan::validate`] still judges the per-kind rules a schema does not express.
pub const WAKE_AUTHOR_CONTRACT: crate::structured_output::OneshotContract =
    crate::structured_output::OneshotContract::new(
        "wake.author",
        "wake_plan",
        wake_plan_schema,
        wake_plan_reply_parses,
    );

/// The one-shot request for one wake-author attempt.
pub fn wake_author_oneshot_params(
    prompt: String,
    provider: &str,
    model: &str,
    variant: Option<&str>,
) -> crate::llm_runner_consumer::oneshot::LlmOneshotParams {
    let policy = crate::short_model_calls::WAKE_AUTHOR;
    crate::llm_runner_consumer::oneshot::LlmOneshotParams {
        prompt,
        comment_review_prefix: None,
        runner: None,
        service_tier_chosen: None,
        provider: provider.to_string(),
        model: model.to_string(),
        variant: variant.map(str::to_string),
        short_call_lane: Some(policy.lane.into()),
        workload: None,
        directory: None,
        contract: Some(WAKE_AUTHOR_CONTRACT),
    }
}

/// The typed failure for a lane that could not produce a valid plan. Callers
/// surface it as-is; there is deliberately no default plan to fall back to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WakeAuthorError {
    /// The last attempt got a reply and the decoder rejected it: a definite
    /// verdict on the model's plan. An earlier attempt may have failed its call.
    NoValidPlan { attempts: usize, last_issue: String },
    /// The last attempt's model call failed (transport, deadline, provider or
    /// account refusal), so no reply was judged and the outcome is unknown rather
    /// than refused. `cause` is the call's error, rendered as `code: message`.
    NoReply { attempts: usize, cause: String },
}

impl WakeAuthorError {
    /// The last attempt's failure text, which routing classifies to record the
    /// route's outcome: a decoder rejection or the failed call's error.
    pub fn last_issue(&self) -> &str {
        match self {
            Self::NoValidPlan { last_issue, .. } => last_issue,
            Self::NoReply { cause, .. } => cause,
        }
    }
}

impl std::fmt::Display for WakeAuthorError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NoValidPlan {
                attempts,
                last_issue,
            } => write!(
                f,
                "wake author produced no valid plan after {attempts} attempt(s): {last_issue}"
            ),
            Self::NoReply { attempts, cause } => write!(
                f,
                "wake author got no reply from the model on its last attempt ({attempts} attempts): {cause}"
            ),
        }
    }
}

impl std::error::Error for WakeAuthorError {}

/// How many model attempts one `wake.author` request makes before it fails. Request
/// liveness derives the op's declared duration from it, so the two cannot drift.
pub const WAKE_AUTHOR_ATTEMPTS: usize = 2;
const _: () = assert!(
    WAKE_AUTHOR_ATTEMPTS > 0,
    "the ladder makes at least one attempt"
);

/// Try the model [`WAKE_AUTHOR_ATTEMPTS`] times with one caller-held role revision and
/// fail with a typed error after the decoder rejects every reply.
///
/// `call` returns `Err` only when the model call itself failed (transport, deadline,
/// provider or account refusal): no reply exists, so there is nothing for the model to
/// correct. Only a reply the decoder rejected becomes the correction notice of the next
/// attempt; after a failed call the next attempt resends the prompt the previous attempt
/// carried instead of telling the model its response was invalid.
pub async fn author_with_role_material_retries<F, Fut>(
    material: &RoleMaterial,
    prose: &str,
    inventory: &str,
    author: &str,
    mut call: F,
) -> Result<WakePlan, WakeAuthorError>
where
    F: FnMut(String) -> Fut,
    Fut: std::future::Future<Output = Result<String, String>>,
{
    debug_assert_eq!(material.inventory_id(), "wake.author");
    // How the most recent attempt failed; the final error reports this one.
    let mut last_failure: Option<WakeAuthorError> = None;
    // The decoder's most recent rejection of an actual reply, if any attempt got one.
    let mut rejection: Option<String> = None;
    for _ in 0..WAKE_AUTHOR_ATTEMPTS {
        let prompt = build_wake_author_prompt_with_issue(
            material,
            prose,
            inventory,
            author,
            rejection.as_deref(),
        );
        match call(prompt).await {
            Ok(reply) => match parse_wake_author_response(&reply) {
                Ok(plan) => return Ok(plan),
                Err(issue) => {
                    let issue = crate::llm_runner_consumer::oneshot_contract_error(issue);
                    rejection = Some(issue.clone());
                    last_failure = Some(WakeAuthorError::NoValidPlan {
                        attempts: WAKE_AUTHOR_ATTEMPTS,
                        last_issue: issue,
                    });
                }
            },
            Err(cause) => {
                last_failure = Some(WakeAuthorError::NoReply {
                    attempts: WAKE_AUTHOR_ATTEMPTS,
                    cause,
                })
            }
        }
    }
    Err(last_failure.expect("WAKE_AUTHOR_ATTEMPTS is at least one, so an attempt failed"))
}

#[cfg(any(test, feature = "test-support"))]
pub mod tests {
    #[cfg(test)]
    use prefrontal_core_store::wake_policy::{
        UrgencyAction, WakePayloadKind, WakeScopeKind, WakeSourceKind, WakeWhenKind,
    };
    use serde_json::json;
    #[cfg(test)]
    use sha2::{Digest, Sha256};

    #[cfg(test)]
    use super::*;

    #[cfg(test)]
    fn wake_material() -> RoleMaterial {
        crate::persona::role::fixture_material("wake.author")
    }

    #[cfg(test)]
    fn schedule_row(schedule_id: &str, when_expr: &str) -> WakeScheduleRow {
        WakeScheduleRow {
            schedule_id: schedule_id.to_owned(),
            tz: None,
            scope_kind: WakeScopeKind::Agent,
            scope_key: "ag_1".to_owned(),
            when_kind: WakeWhenKind::Cron,
            when_expr: when_expr.to_owned(),
            condition_ref: None,
            payload_kind: WakePayloadKind::WakePrompt,
            payload_json: "{\"prompt\":\"morning\"}".to_owned(),
            mint_work_allowed: false,
            created_by_kind: prefrontal_core_store::wake_policy::WakeScheduleCreator::Agent,
            one_shot: false,
            in_flight_slot: None,
            next_fire_at: None,
            last_fired_at: None,
            failed_at: None,
            created_by: "agent:ag_1".to_owned(),
            created_at: 1,
            updated_at: 1,
        }
    }

    #[cfg(test)]
    fn policy_row(policy_id: &str) -> WakePolicyRow {
        WakePolicyRow {
            policy_id: policy_id.to_owned(),
            scope_kind: WakeScopeKind::Agent,
            scope_key: "ag_1".to_owned(),
            source_kind: WakeSourceKind::Schedule,
            source_key: String::new(),
            urgency_action: Some(UrgencyAction::Wake),
            min_interval_ms: Some(60_000),
            coalesce_window_ms: None,
            debounce_ms: None,
            debounce_cap_ms: None,
            quiet_start_local: None,
            quiet_end_local: None,
            quiet_zone: None,
            break_through: Some(false),
            created_by: "agent:ag_1".to_owned(),
            created_at: 1,
            updated_at: 1,
        }
    }

    /// INVENTORY INCLUSION: the prompt for a caller with existing schedules
    /// and policies includes their formatted inventory lines, so the model
    /// can reuse instead of duplicate. Mutation proof: drop the inventory
    /// section from `build_wake_author_prompt` (or empty `format_inventory`)
    /// and this test reddens.
    #[cfg(test)]
    #[test]
    fn prompt_for_caller_with_existing_rows_contains_them() {
        let mut schedule = schedule_row("ws_abc123", "0 9 * * *");
        schedule.tz = Some("Europe/Madrid".to_owned());
        let inventory = format_inventory(&[schedule], &[policy_row("wp_def456")]);
        let prompt = build_wake_author_prompt(
            &wake_material(),
            "wake me every morning",
            &inventory,
            &author_section(WakeAuthorKind::Agent, "ag_1"),
            false,
        );
        assert!(prompt.contains("ws_abc123"), "schedule row listed");
        assert!(prompt.contains("0 9 * * *"), "schedule when_expr listed");
        assert!(prompt.contains("tz=Europe/Madrid"), "schedule zone listed");
        assert!(prompt.contains("wp_def456"), "policy row listed");
        assert!(prompt.contains("CURRENT INVENTORY"));
        assert!(prompt.contains("agent ag_1"), "author identity listed");
        // The retry instruction is absent on the first attempt.
        assert!(!prompt.contains("previous response was invalid"));
    }

    #[cfg(test)]
    #[test]
    fn empty_inventory_renders_none_marker() {
        assert_eq!(format_inventory(&[], &[]), "(none)");
    }

    #[cfg(test)]
    #[test]
    // Pin the rendered author prompt so changes to its schedule vocabulary
    // require an explicit update to this length and digest.
    fn wake_decoder_error_retry_prompt_bytes_are_pinned() {
        let prompt = build_wake_author_prompt_with_issue(
            &wake_material(),
            "wake me",
            "none",
            "agent:test",
            Some("decoder error"),
        );
        assert_eq!(
            (
                prompt.len(),
                format!("{:x}", Sha256::digest(prompt.as_bytes()))
            ),
            (
                3_522,
                "f4fd7181193a5035e613caed8a77a47697793c2389318d2d165c2e4017a9d8a4".to_string()
            )
        );
    }

    #[cfg(test)]
    #[test]
    fn retry_prompt_carries_the_invalid_notice() {
        let prompt = build_wake_author_prompt(
            &wake_material(),
            "wake me",
            "(none)",
            &author_section(WakeAuthorKind::Primary, "operator"),
            true,
        );
        assert!(prompt.contains("previous response was invalid"));
        assert!(prompt.contains("primary operator session operator"));
    }

    pub fn valid_plan_json() -> String {
        json!({
            "intent_prose": "wake me at nine every morning",
            "plan_kind": "schedule",
            "policy_row": { "source_kind": "schedule", "urgency_action": "wake" },
            "schedule": {
                "when_kind": "cron",
                "when_expr": "0 9 * * *",
                "payload_kind": "wake_prompt",
                "payload": { "prompt": "morning check" },
            },
            "explanation": "I will wake you at nine every morning.",
        })
        .to_string()
    }

    #[cfg(test)]
    #[test]
    fn parse_accepts_plain_and_fenced_plans() {
        parse_wake_author_response(&valid_plan_json()).expect("plain plan parses");
        let fenced = format!("```json\n{}\n```", valid_plan_json());
        parse_wake_author_response(&fenced).expect("fenced plan parses");
    }

    #[cfg(test)]
    #[test]
    fn parse_refuses_condition_script_as_an_unknown_plan_kind() {
        let plan = json!({
            "intent_prose": "watch the release",
            "plan_kind": "condition_script",
            "policy_row": { "source_kind": "condition", "source_key": "release_watch" },
            "script": {
                "source": "export default function probe() { return true; }",
                "return_schema": { "kind": "bool" },
                "cursor_semantics": "once",
            },
            "registration": {
                "target": "plexus",
                "name": "release_watch",
                "connection_id": "github",
                "actions": ["releases.list"],
                "cadence_s": 60,
            },
            "explanation": "I will watch the release once.",
        });
        let error = parse_wake_author_response(&plan.to_string()).expect_err("probe plan refused");
        assert!(
            error.contains("unknown variant `condition_script`"),
            "{error}"
        );
        assert!(!error.contains("condition_runner_retired"), "{error}");
    }

    #[cfg(test)]
    #[test]
    fn parse_accepts_existing_watch_plan() {
        let plan = json!({
            "intent_prose": "reuse the release watch",
            "plan_kind": "existing_watch",
            "policy_row": { "source_kind": "external_event", "source_key": "release_watch" },
            "explanation": "I will reuse the release watch.",
        });
        let parsed = parse_wake_author_response(&plan.to_string()).expect("watch plan parses");
        assert_eq!(parsed.plan_kind.as_str(), "existing_watch");
        assert!(parsed.schedule.is_none());
    }

    #[cfg(test)]
    #[test]
    fn parse_refuses_condition_sources_and_schedule_condition_refs() {
        let mut plan: serde_json::Value = serde_json::from_str(&valid_plan_json()).unwrap();
        plan["policy_row"]["source_kind"] = json!("condition");
        let error = parse_wake_author_response(&plan.to_string()).expect_err("condition refused");
        assert!(error.contains("unknown variant `condition`"), "{error}");

        plan["policy_row"]["source_kind"] = json!("schedule");
        plan["schedule"]["condition_ref"] = json!("release_watch");
        let error =
            parse_wake_author_response(&plan.to_string()).expect_err("condition ref refused");
        assert!(error.contains("unknown field `condition_ref`"), "{error}");
    }

    /// NO SILENT DEFAULT: invalid replies are retried once with a correction
    /// notice, then the lane fails with a typed error carrying the last
    /// issue. Mutation proof: make the retry loop return a default plan
    /// instead of `Err` and this test reddens.
    #[cfg(test)]
    #[tokio::test]
    async fn invalid_replies_retry_then_surface_typed_failure() {
        let mut prompts = Vec::new();
        let error = author_with_role_material_retries(
            &wake_material(),
            "wake me",
            "(none)",
            "AUTHOR",
            |prompt| {
                prompts.push(prompt);
                async { Ok("not a plan".to_string()) }
            },
        )
        .await
        .expect_err("no valid plan");
        assert_eq!(prompts.len(), 2, "exactly two attempts");
        assert!(prompts[1].contains("previous response was invalid"));
        match error {
            WakeAuthorError::NoValidPlan {
                attempts,
                last_issue,
            } => {
                assert_eq!(attempts, 2);
                assert!(last_issue.contains("plan JSON"));
                assert_eq!(
                    crate::llm_runner_consumer::oneshot_failure_route_outcome(&last_issue),
                    crate::routing_wire::RouteOutcome::ContractError,
                );
            }
            other => panic!("rejected replies must end as NoValidPlan: {other:?}"),
        }
    }

    #[cfg(test)]
    #[tokio::test]
    async fn valid_reply_on_second_attempt_succeeds() {
        let mut calls = 0;
        let plan = author_with_role_material_retries(
            &wake_material(),
            "wake me",
            "(none)",
            "AUTHOR",
            |_prompt| {
                calls += 1;
                let reply = if calls == 1 {
                    "garbage".to_string()
                } else {
                    valid_plan_json()
                };
                async move { Ok(reply) }
            },
        )
        .await
        .expect("second attempt valid");
        assert_eq!(calls, 2);
        assert_eq!(plan.plan_kind.as_str(), "schedule");
    }

    #[cfg(test)]
    #[tokio::test]
    async fn retry_prompt_quotes_the_validator_issue() {
        // A systematic mistake repeats verbatim when the model only hears
        // "invalid": the second pass must quote the decoder's own words.
        let mut prompts: Vec<String> = Vec::new();
        let error = author_with_role_material_retries(
            &wake_material(),
            "wake me",
            "(none)",
            "AUTHOR",
            |prompt| {
                prompts.push(prompt);
                async { Ok("{\"not\":\"a plan\"}".to_string()) }
            },
        )
        .await
        .expect_err("no valid plan");
        let WakeAuthorError::NoValidPlan { last_issue, .. } = error else {
            panic!("rejected replies must end as NoValidPlan: {error:?}");
        };
        assert_eq!(prompts.len(), 2);
        assert!(
            prompts[1].contains("The validator rejected it with:"),
            "retry prompt must carry the issue: {}",
            prompts[1]
        );
        assert!(
            prompts[1].contains(last_issue.split(':').next().unwrap_or("plan")),
            "retry prompt must quote the actual issue text"
        );
        assert!(!prompts[0].contains("previous response was invalid"));
    }

    #[cfg(test)]
    #[test]
    fn rendered_contract_only_offers_schedules_and_existing_watches() {
        let contract = crate::persona::role::contract::sidekick::derive_wake_author_contract();
        assert!(contract.contains("\"schedule\" | \"existing_watch\""));
        for removed in [
            "condition_script",
            "condition_ref",
            "\"script\"",
            "\"registration\"",
        ] {
            assert!(
                !contract.contains(removed),
                "contract still offers {removed}"
            );
        }
    }

    #[cfg(test)]
    #[tokio::test]
    async fn failed_call_is_not_quoted_as_a_validator_rejection() {
        // A failed model call produced no reply, so the next attempt must not tell the
        // model its previous response was invalid or quote the transport error as the
        // validator's words: it resends the first attempt's prompt unchanged.
        let mut prompts: Vec<String> = Vec::new();
        let plan = author_with_role_material_retries(
            &wake_material(),
            "wake me",
            "(none)",
            "AUTHOR",
            |prompt| {
                prompts.push(prompt);
                let reply = if prompts.len() == 1 {
                    Err("timeout: llm.oneshot timed out after 1000ms".to_string())
                } else {
                    Ok(valid_plan_json())
                };
                async move { reply }
            },
        )
        .await
        .expect("second attempt valid");
        assert_eq!(plan.plan_kind.as_str(), "schedule");
        assert_eq!(prompts.len(), 2);
        assert!(
            !prompts[1].contains("previous response was invalid"),
            "retry after a failed call must not claim an invalid reply: {}",
            prompts[1]
        );
        assert!(!prompts[1].contains("timed out"));
        assert_eq!(prompts[0], prompts[1]);
    }

    #[cfg(test)]
    #[tokio::test]
    async fn model_errors_count_against_the_ladder() {
        let error = author_with_role_material_retries(
            &wake_material(),
            "wake me",
            "(none)",
            "AUTHOR",
            |_prompt| async { Err("llm unavailable".to_string()) },
        )
        .await
        .expect_err("no valid plan");
        match error {
            WakeAuthorError::NoReply { attempts, cause } => {
                assert_eq!(attempts, 2);
                assert_eq!(cause, "llm unavailable");
            }
            other => panic!("a failed last call must end as NoReply: {other:?}"),
        }
    }

    #[cfg(test)]
    #[tokio::test]
    async fn rejected_reply_then_failed_call_reports_no_reply() {
        // The last attempt got no reply, so its outcome is unknown: the earlier
        // rejection must not turn the result into a definite plan refusal.
        let mut calls = 0;
        let error = author_with_role_material_retries(
            &wake_material(),
            "wake me",
            "(none)",
            "AUTHOR",
            |_prompt| {
                calls += 1;
                let reply = if calls == 1 {
                    Ok("not a plan".to_string())
                } else {
                    Err("timeout: llm.oneshot timed out after 1000ms".to_string())
                };
                async move { reply }
            },
        )
        .await
        .expect_err("no plan");
        assert_eq!(
            error,
            WakeAuthorError::NoReply {
                attempts: 2,
                cause: "timeout: llm.oneshot timed out after 1000ms".to_string(),
            }
        );
        assert_eq!(
            error.to_string(),
            "wake author got no reply from the model on its last attempt (2 attempts): timeout: llm.oneshot timed out after 1000ms"
        );
        assert_eq!(
            error.last_issue(),
            "timeout: llm.oneshot timed out after 1000ms"
        );
    }

    #[cfg(test)]
    #[tokio::test]
    async fn failed_call_then_rejected_reply_reports_no_valid_plan() {
        // The last attempt's reply was judged and rejected: a definite verdict,
        // carrying the rejection rather than the earlier call's error.
        let mut calls = 0;
        let error = author_with_role_material_retries(
            &wake_material(),
            "wake me",
            "(none)",
            "AUTHOR",
            |_prompt| {
                calls += 1;
                let reply = if calls == 1 {
                    Err("llm unavailable".to_string())
                } else {
                    Ok("not a plan".to_string())
                };
                async move { reply }
            },
        )
        .await
        .expect_err("no valid plan");
        match &error {
            WakeAuthorError::NoValidPlan {
                attempts,
                last_issue,
            } => {
                assert_eq!(*attempts, 2);
                assert!(last_issue.starts_with("reply_contract_error: plan JSON"));
                assert_eq!(error.last_issue(), last_issue);
            }
            other => panic!("a rejected last reply must end as NoValidPlan: {other:?}"),
        }
    }
}
