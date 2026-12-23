//! The JSON reply contracts of Athena consult and spec campaign sends.
//!
//! Each contract names one kind of model call whose reply core decodes as one JSON value,
//! and carries the JSON Schema Broca shapes that reply with (see
//! [`crate::structured_output`]). Tool-free sends (Athena classify and synthesis, campaign
//! proposals) use `final_text` mode, so the JSON stays in the run's
//! final text. Panel seats (Athena panel members, spec reviewers and the spec aggregator)
//! run a tool loop, so they use `submit_tool` mode: Broca adds a `submit_result` tool whose
//! input schema is the contract, and the run ends at that call with the value on
//! `run.status` / `run.result` as `structured_output.value`.
//!
//! A schema is generated with schemars from the type the reply decodes into where one
//! exists (the classify plan, the spec member and aggregator replies). Where core decodes
//! the reply as loose JSON and checks it by hand, a schema type below mirrors the shape the
//! role's contract text asks for and the hand-written check accepts. Schemas are closed to
//! the strict structured-output subset by [`schema_for`]. The text
//! decoder each harvest already runs stays the backstop: it decodes the submitted value,
//! or the final text when Broca reported no value.

use prefrontal_base::gather::reply::reply_json_candidates;
use prefrontal_core::campaign::{SpecAggregatorReply, SpecMemberReply};
use prefrontal_core::consult::types::{
    ConsultKind, ConsultPhase, EvidenceRequest, VerdictClaim, VerdictStatus,
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use cortexkit_role_llm_runner::structured_output::Mode;
use prefrontal_base::structured_output::{schema_for, OneshotContract};

// Seats cannot submit a recovered verdict. Keep the existing schema definition name.
#[derive(JsonSchema)]
#[schemars(rename = "VerdictStatus", rename_all = "snake_case")]
#[allow(dead_code)]
enum SubmittedVerdictStatus {
    Final,
    ForcedFinal,
    NeedMoreContext,
    Abstain,
}

/// The Athena panel member verdict, as `validate_member_verdict` accepts it and the
/// `athena.panel_member` contract text describes it.
#[derive(Deserialize, JsonSchema)]
#[allow(dead_code)]
struct PanelMemberVerdictReply {
    member_id: String,
    round: u32,
    #[schemars(with = "SubmittedVerdictStatus")]
    verdict_status: VerdictStatus,
    /// Informational: normalization overwrites it, and the check accepts a token, a
    /// watermark or a citation list. The schema asks for the `P<round>` token the role's
    /// contract text names, because a strict provider needs every member typed.
    #[schemars(with = "String")]
    based_on: Value,
    basis_watermark: i64,
    claims: Vec<VerdictClaim>,
    residual_gaps: Vec<String>,
    narrative: String,
    #[serde(default)]
    requests: Vec<EvidenceRequest>,
}

/// The Athena synthesizer's reply, as `merge_aggregator_narrative` accepts it.
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[allow(dead_code)]
struct SynthesisReply {
    narrative: String,
    recommendation: Vec<String>,
}

/// One campaign proposal, as the campaign proposal harvest reads it.
#[derive(Deserialize, JsonSchema)]
#[allow(dead_code)]
struct CampaignProposalReply {
    title: String,
    hypothesis: String,
    patch: String,
    #[serde(default)]
    build_on: Option<String>,
    confidence: f64,
    expected_risk: String,
}

fn decoded(text: &str) -> Option<Value> {
    crate::consult::reply_contracts::parse_consult_json(text)
}

fn classify_schema() -> Value {
    schema_for::<crate::consult::reply_contracts::ClassifiedPlan>()
}

fn classify_parses(text: &str) -> bool {
    decoded(text)
        .is_some_and(|plan| crate::consult::reply_contracts::validate_classified_plan(&plan))
}

fn synthesis_schema() -> Value {
    schema_for::<SynthesisReply>()
}

fn synthesis_parses(text: &str) -> bool {
    decoded(text).is_some_and(|reply| {
        serde_json::from_value::<SynthesisReply>(reply)
            .is_ok_and(|reply| !reply.narrative.trim().is_empty())
    })
}

fn campaign_proposal_schema() -> Value {
    schema_for::<CampaignProposalReply>()
}

fn campaign_proposal_parses(text: &str) -> bool {
    decoded(text)
        .is_some_and(|reply| serde_json::from_value::<CampaignProposalReply>(reply).is_ok())
}

fn panel_member_schema() -> Value {
    schema_for::<PanelMemberVerdictReply>()
}

fn panel_member_parses(text: &str) -> bool {
    decoded(text)
        .is_some_and(|verdict| crate::consult::reply_contracts::validate_member_verdict(&verdict))
}

fn spec_member_schema() -> Value {
    schema_for::<SpecMemberReply>()
}

fn spec_member_parses(text: &str) -> bool {
    decoded(text).is_some_and(|reply| serde_json::from_value::<SpecMemberReply>(reply).is_ok())
}

/// A correction of finding ids in `chair_supply` uses this same submit tool, with
/// empty section and finding lists and a null summary instead of repeating the merged draft.
fn spec_aggregator_schema() -> Value {
    schema_for::<SpecAggregatorReply>()
}

fn spec_aggregator_parses(text: &str) -> bool {
    decoded(text).is_some_and(|reply| serde_json::from_value::<SpecAggregatorReply>(reply).is_ok())
}

/// Best-effort schemas can reject harmless legacy spellings or extra metadata that
/// the typed aggregate decoder understands. Recover only a complete ordinary reply,
/// and keep its original JSON for the phase decoder and unknown-field ledger.
/// Skipped sibling calls cannot be recovered: an undispatched emit_section may
/// carry a body the fold still needs. Enforced schema violations always re-ask.
pub fn best_effort_spec_aggregator_reply(
    contract: &OneshotContract,
    report: &prefrontal_base::structured_output::RunReport,
) -> Option<String> {
    if contract.id != SPEC_AGGREGATOR_CONTRACT.id
        || report.enforcement != "best_effort"
        || !report.validation_failed()
        || report
            .mode
            .as_deref()
            .is_some_and(|mode| mode != "submit_tool")
        || report
            .skipped_siblings
            .as_ref()
            .is_some_and(|calls| !calls.is_empty())
    {
        return None;
    }
    let value = report.value.as_ref()?;
    let schema = contract.schema();
    if !schema["required"]
        .as_array()?
        .iter()
        .all(|key| key.as_str().is_some_and(|key| value.get(key).is_some()))
        || value["schema"] != prefrontal_core::campaign::SPEC_AGGREGATOR_REPLY_SCHEMA_V1
        || value["summary"].as_str().is_none()
    {
        return None;
    }
    let reply: SpecAggregatorReply = serde_json::from_value(value.clone()).ok()?;
    reply.validate().ok()?;
    if let Some(assessment) = reply.convergence_assessment.as_ref() {
        serde_json::from_value::<prefrontal_core::campaign::convergence::ConvergenceAssessment>(
            assessment.clone(),
        )
        .ok()?;
    }
    Some(value.to_string())
}

/// The reply to decode from a `submit_tool` run whose value Broca checked against the
/// contract's schema only as best effort (the route could not enforce it, for example an
/// unknown catalog entry) and found outside it. The schema core sends is closed to the
/// strict subset, so it requires every member, including members the decoder fills with a
/// default when they are left out (the spec member's `schema` marker, an Athena claim's
/// `contra_evidence_refs`). A model that is only asked to follow that schema writes what
/// the role prompt shows, and refusing its reply for a member the decoder would default
/// refuses an answer core can use. Such a reply is kept when the contract's own decoder
/// accepts it: a member the decoder truly requires (a spec member's `findings`) still
/// refuses it, and the phase decoder that reads the reply next still applies its checks.
/// The spec aggregator keeps its stricter recovery, which takes only a complete reply
/// (see [`best_effort_spec_aggregator_reply`]). An enforced schema's failure always
/// refuses the reply.
pub fn best_effort_decoded_reply(
    contract: &OneshotContract,
    report: &prefrontal_base::structured_output::RunReport,
) -> Option<String> {
    if contract.id == SPEC_AGGREGATOR_CONTRACT.id {
        return best_effort_spec_aggregator_reply(contract, report);
    }
    let submit_tool = match report.mode.as_deref() {
        Some(mode) => mode == Mode::SubmitTool.as_str(),
        None => contract.mode() == Mode::SubmitTool,
    };
    if !submit_tool || report.enforcement != "best_effort" || !report.validation_failed() {
        return None;
    }
    let value = report.value.as_ref().filter(|value| !value.is_null())?;
    let text = value.to_string();
    contract.reply_parses(&text).then_some(text)
}

pub const ATHENA_CLASSIFY_CONTRACT: OneshotContract = OneshotContract::new(
    "athena.classify",
    "athena_classify_plan",
    classify_schema,
    classify_parses,
);

pub const ATHENA_SYNTHESIS_CONTRACT: OneshotContract = OneshotContract::new(
    "athena.synthesizer",
    "athena_synthesis",
    synthesis_schema,
    synthesis_parses,
);

pub const CAMPAIGN_PROPOSAL_CONTRACT: OneshotContract = OneshotContract::new(
    "campaign.proposal",
    "campaign_proposal",
    campaign_proposal_schema,
    campaign_proposal_parses,
);

pub const ATHENA_PANEL_MEMBER_CONTRACT: OneshotContract = OneshotContract::submit_tool(
    "athena.panel_member",
    "athena_member_verdict",
    panel_member_schema,
    panel_member_parses,
);

pub const SPEC_MEMBER_CONTRACT: OneshotContract = OneshotContract::submit_tool(
    "spec.member",
    "spec_member_reply",
    spec_member_schema,
    spec_member_parses,
);

pub const SPEC_AGGREGATOR_CONTRACT: OneshotContract = OneshotContract::submit_tool(
    "spec.aggregator",
    "spec_aggregator_reply",
    spec_aggregator_schema,
    spec_aggregator_parses,
);

/// Every contract this module defines, tool-free first.
pub const ALL: [OneshotContract; 6] = [
    ATHENA_CLASSIFY_CONTRACT,
    ATHENA_SYNTHESIS_CONTRACT,
    CAMPAIGN_PROPOSAL_CONTRACT,
    ATHENA_PANEL_MEMBER_CONTRACT,
    SPEC_MEMBER_CONTRACT,
    SPEC_AGGREGATOR_CONTRACT,
];

/// The contract a consult attempt's send carries, by the attempt's consult kind, phase and
/// subject. `None` for sends whose reply is not one of these contracts (gathers, the
/// campaign discussion and planner, spec regathers, ruling application passes, the
/// mint-only aggregator, slice-plan re-asks). Campaign proposals are built outside the
/// shared attempt builder, which attaches [`CAMPAIGN_PROPOSAL_CONTRACT`] itself.
pub fn for_attempt(
    kind: ConsultKind,
    phase: ConsultPhase,
    subject_key: &str,
) -> Option<OneshotContract> {
    let seat = is_member_seat(subject_key);
    match (kind, phase) {
        (_, ConsultPhase::Classify) => Some(ATHENA_CLASSIFY_CONTRACT),
        (ConsultKind::Verdict, ConsultPhase::Synthesize) if subject_key == "aggregator" => {
            Some(ATHENA_SYNTHESIS_CONTRACT)
        }
        (ConsultKind::Verdict, ConsultPhase::Fanout) if seat => Some(ATHENA_PANEL_MEMBER_CONTRACT),
        (ConsultKind::Spec, ConsultPhase::Fanout) if seat => Some(SPEC_MEMBER_CONTRACT),
        (ConsultKind::Spec, ConsultPhase::Merge)
            if crate::spec::is_spec_aggregator_merge(kind, phase, subject_key) =>
        {
            Some(SPEC_AGGREGATOR_CONTRACT)
        }
        _ => None,
    }
}

/// The contract with this id, among the ones this module defines.
pub fn by_id(id: &str) -> Option<OneshotContract> {
    ALL.into_iter().find(|contract| contract.id == id)
}

/// Whether `subject_key` names a panel seat (`slot<N>:<route>`).
fn is_member_seat(subject_key: &str) -> bool {
    subject_key
        .strip_prefix("slot")
        .and_then(|rest| rest.split_once(':'))
        .is_some_and(|(slot, _)| !slot.is_empty() && slot.bytes().all(|byte| byte.is_ascii_digit()))
}

#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum ClassifiedRoute {
    #[default]
    Verdict,
    Spec,
}

/// Also the classify contract's schema type: its generated JSON Schema is what a classify
/// send carries as `structured_output`, so the schema and this decoder cannot drift.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ClassifiedPlan {
    pub schema: i64,
    #[serde(default)]
    pub route: ClassifiedRoute,
    pub class: String,
    #[serde(alias = "evidenceMode")]
    pub evidence_mode: String,
    #[serde(alias = "executionMode")]
    pub execution_mode: String,
    #[serde(alias = "panelSpec")]
    pub panel_spec: ClassifiedPanelSpec,
    #[serde(default = "default_true")]
    pub gather: bool,
    #[serde(default)]
    pub spec: Option<ClassifiedSpec>,
}

pub fn parse_consult_json(text: &str) -> Option<Value> {
    serde_json::from_str(text.trim()).ok().or_else(|| {
        // Prefer a complete-looking reply over smaller examples quoted in prose.
        // For equally long objects, prefer the later one.
        reply_json_candidates(text)
            .map(str::trim)
            .filter_map(|json| {
                serde_json::from_str::<Value>(json)
                    .ok()
                    .filter(Value::is_object)
                    .map(|value| (json.len(), value))
            })
            .max_by_key(|(len, _)| *len)
            .map(|(_, value)| value)
    })
}

/// The intent vocabulary a Verdict-route class must name after normalization.
fn is_verdict_intent(class: &str) -> bool {
    matches!(
        class,
        "DIAGNOSE"
            | "AUDIT"
            | "PLAN"
            | "EVALUATE"
            | "EXPLAIN"
            | "CREATE"
            | "PERSPECTIVES"
            | "FREEFORM"
    )
}

pub fn validate_classified_plan(value: &Value) -> bool {
    validated_classifier_class(value).is_some()
}

/// Validate the plan and return the canonical class to persist with it.
pub(crate) fn validated_classifier_class(value: &Value) -> Option<String> {
    let class = value.get("class")?.as_str()?.trim().to_ascii_uppercase();
    let valid = serde_json::from_value::<ClassifiedPlan>(value.clone()).is_ok_and(|plan| {
        let route_valid = match plan.route {
            ClassifiedRoute::Spec => {
                class == "SPEC"
                    && plan.spec.as_ref().is_some_and(|spec| {
                        !spec.draft_path.trim().is_empty()
                            && matches!(
                                spec.complexity_estimate.as_str(),
                                "small" | "medium" | "large"
                            )
                            && matches!(spec.rigor_assessed.as_str(), "r1" | "r2" | "r3")
                    })
            }
            // DESIGN_REVIEW is a consult class the classify prompt offers but not
            // one of the verdict intents (that list still calls it PLAN), so it is
            // accepted by name rather than through the intent vocabulary.
            ClassifiedRoute::Verdict => class == "DESIGN_REVIEW" || is_verdict_intent(&class),
        };
        plan.schema == 1
            && route_valid
            && plan
                .panel_spec
                .size
                .is_none_or(|size| (1..=8).contains(&size))
            && matches!(
                plan.evidence_mode.as_str(),
                "shared" | "hybrid" | "independent"
            )
            && matches!(
                plan.execution_mode.as_str(),
                "vocabulary-restricted" | "full-session"
            )
            && plan
                .panel_spec
                .iq_floor
                .map_or(true, |iq| iq.is_finite() && (0.0..=100.0).contains(&iq))
            && plan
                .panel_spec
                .temperature_spread
                .as_ref()
                .map_or(true, |spread| {
                    spread.iter().all(|temperature| {
                        temperature.is_finite() && (0.0..=2.0).contains(temperature)
                    })
                })
    });
    valid.then_some(class)
}

pub fn validate_member_verdict(value: &Value) -> bool {
    // The seat's `based_on` is informational: normalization overwrites it with
    // the module's own `P<round>` token. The contract used to read "P<round> or
    // <watermark>", and seats answered with the package header's evidence sha
    // (`@ 520b244a9ead`), which the old `P<digits>`-or-integer check refused;
    // three of four seats died that way on one audit with every claim intact.
    // Any non-empty string, non-negative integer, or citation list is accepted.
    let based_on_ok = value.get("based_on").is_some_and(|based_on| {
        based_on.as_i64().is_some_and(|watermark| watermark >= 0)
            || based_on
                .as_str()
                .is_some_and(|token| !token.trim().is_empty())
            || based_on
                .as_array()
                .is_some_and(|citations| citations.iter().all(Value::is_string))
    });
    let status_ok = value
        .get("verdict_status")
        .and_then(Value::as_str)
        .is_some_and(|status| {
            matches!(
                status,
                "final" | "forced_final" | "need_more_context" | "abstain"
            )
        });
    // The contract promises `confidence: <float 0.0..1.0>`; a percentage-scale
    // or negative value used to pass both admission checks unchanged and render
    // as an ordinary claim confidence. Out of range is a schema
    // refusal like any other, so the seat's correction digest names it.
    let claims_ok = value
        .get("claims")
        .and_then(Value::as_array)
        .is_some_and(|claims| {
            claims.iter().all(|claim| {
                claim
                    .get("evidence_refs")
                    .and_then(Value::as_array)
                    .is_some_and(|refs| refs.iter().all(Value::is_string))
                    && claim
                        .get("confidence")
                        .and_then(Value::as_f64)
                        .is_some_and(|confidence| (0.0..=1.0).contains(&confidence))
            })
        });
    status_ok
        && based_on_ok
        && claims_ok
        && value
            .get("residual_gaps")
            .and_then(Value::as_array)
            .is_some()
        && value
            .get("narrative")
            .and_then(Value::as_str)
            .is_some_and(|narrative| !narrative.trim().is_empty())
}

#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub struct ClassifiedSpec {
    pub draft_path: String,
    #[serde(default)]
    pub draft_digest: Option<String>,
    pub complexity_estimate: String,
    pub rigor_assessed: String,
    #[serde(default)]
    pub rigor_user_ceiling: Option<String>,
    #[serde(default)]
    pub validation_only: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ClassifiedPanelSpec {
    #[serde(default)]
    pub size: Option<usize>,
    #[serde(default, alias = "iqFloor")]
    pub iq_floor: Option<f64>,
    #[serde(default)]
    pub diversity: Option<String>,
    #[serde(default)]
    pub class: Option<String>,
    #[serde(default, alias = "temperatureSpread")]
    pub temperature_spread: Option<Vec<f64>>,
}

fn default_true() -> bool {
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_core::consult::types::MemberVerdict;
    use serde_json::json;

    #[test]
    fn partial_verdict_round_trips_but_cannot_be_submitted() {
        let contract = ATHENA_PANEL_MEMBER_CONTRACT;
        let schema = contract.schema();
        assert_eq!(
            schema["$defs"]["VerdictStatus"]["enum"],
            json!(["final", "forced_final", "need_more_context", "abstain"])
        );
        let validator = jsonschema::validator_for(&schema).unwrap();
        let mut reply = json!({
            "member_id": "m0",
            "round": 0,
            "verdict_status": "final",
            "based_on": "P0",
            "basis_watermark": 1,
            "claims": [],
            "residual_gaps": [],
            "narrative": "A complete reply.",
            "requests": []
        });
        assert!(validator.is_valid(&reply));
        assert!(contract.reply_parses(&reply.to_string()));

        reply["verdict_status"] = json!("partial");
        assert!(!validator.is_valid(&reply));
        assert!(!contract.reply_parses(&reply.to_string()));

        let stored: MemberVerdict = serde_json::from_value(reply).unwrap();
        assert_eq!(stored.verdict_status, VerdictStatus::Partial);
        assert_eq!(
            serde_json::to_value(stored).unwrap()["verdict_status"],
            json!("partial")
        );
    }
}

#[cfg(test)]
mod reply_with_trailing_text_tests {
    use super::parse_consult_json;

    const VERDICT: &str = r#"{"status":"done","claims":[],"requests":[]}"#;

    /// An unfenced reply object followed by a note mentioning a brace pair.
    #[test]
    fn consult_reply_followed_by_a_brace_note_is_found() {
        let text = format!("{VERDICT}\n\nClaim ids follow the form {{c<n>}}.");
        assert_eq!(
            parse_consult_json(&text).and_then(|value| value.get("status").cloned()),
            Some(serde_json::json!("done"))
        );
    }

    /// An unfenced reply object after prose quoting an unclosed code fragment.
    #[test]
    fn consult_reply_after_an_unclosed_brace_in_prose_is_found() {
        let text = format!("The guard is `if ready {{` and never closes.\n\n{VERDICT}");
        assert_eq!(
            parse_consult_json(&text).and_then(|value| value.get("status").cloned()),
            Some(serde_json::json!("done"))
        );
    }

    /// An unfenced reply object after a ```json example quoted in the analysis.
    #[test]
    fn consult_reply_after_a_json_example_fence_is_the_reply_not_the_example() {
        let text = format!(
            "The config it reads:\n```json\n{{\"port\": 8080}}\n```\n\nVerdict:\n{VERDICT}"
        );
        assert_eq!(
            parse_consult_json(&text).and_then(|value| value.get("status").cloned()),
            Some(serde_json::json!("done"))
        );
    }

    #[test]
    fn consult_uses_a_bare_fence_and_keeps_nested_objects_in_the_reply() {
        let text =
            "Reply:\n```\n{\"status\":\"done\",\"claim\":{\"id\":\"c1\"}}\n```\n```json\n[]\n```";
        assert_eq!(
            parse_consult_json(text),
            Some(serde_json::json!({"status": "done", "claim": {"id": "c1"}}))
        );
    }
}

#[cfg(test)]
mod reply_beside_example_tests {
    use super::{parse_consult_json, ATHENA_CLASSIFY_CONTRACT};

    const VERDICT: &str = r#"{"status":"done","claims":[],"requests":[]}"#;
    const PLAN: &str = r#"{"schema":1,"class":"AUDIT","evidence_mode":"shared","execution_mode":"full-session","panel_spec":{"size":3}}"#;

    #[test]
    fn fenced_reply_followed_by_an_inline_json_example_is_the_reply() {
        let text = format!(
            "```json\n{VERDICT}\n```\nEach request names one file, for example `{{\"path\": \"src/lib.rs\"}}`."
        );
        assert_eq!(
            parse_consult_json(&text).and_then(|value| value.get("status").cloned()),
            Some(serde_json::json!("done"))
        );
    }

    #[test]
    fn classify_plan_followed_by_an_empty_object_note_parses() {
        let fenced = format!("```json\n{PLAN}\n```");
        assert!(ATHENA_CLASSIFY_CONTRACT.reply_parses(&fenced));
        let text = format!("{fenced}\nI left panel_spec at its defaults rather than `{{}}`.");
        assert!(ATHENA_CLASSIFY_CONTRACT.reply_parses(&text));
    }

    #[test]
    fn equally_long_objects_prefer_the_later_one() {
        let text = concat!(
            "```json\n        {\"status\":\"wait\"}\n```\n",
            "```json\n\u{a0}{\"status\":\"done\"}\n```\nNote: `{}`."
        );
        assert_eq!(
            parse_consult_json(text),
            Some(serde_json::json!({"status": "done"}))
        );
    }
}
