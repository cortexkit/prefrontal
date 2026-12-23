use prefrontal_core::campaign::spec::{SpecFinding, SpecFindingCategory};
use prefrontal_core::consult::{ClaimStance, VerdictClaim};
use prefrontal_core_store::{SeatRecordInput, SeatRecordRefusal, SeatRecordTool};
use schemars::JsonSchema;
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::{json, Value};

// Every non-ID field is nullable in the provider schema so a withdrawal can
// supply just its ID and reason. Admission decodes the chosen operation below.
#[derive(JsonSchema)]
#[allow(dead_code)]
pub struct RecordClaimInput {
    id: String,
    statement: Option<String>,
    stance: Option<ClaimStance>,
    target_claim_id: Option<String>,
    confidence: Option<f64>,
    evidence_refs: Option<Vec<String>>,
    contra_evidence_refs: Option<Vec<String>>,
    withdrawn: Option<bool>,
    reason: Option<String>,
}

#[derive(JsonSchema)]
#[allow(dead_code)]
pub struct RecordFindingInput {
    id: String,
    category: Option<SpecFindingCategory>,
    section: Option<String>,
    blocking: Option<bool>,
    detail: Option<String>,
    question: Option<String>,
    #[schemars(rename = "where")]
    where_to_look: Option<WhereToLook>,
    withdrawn: Option<bool>,
    reason: Option<String>,
}

#[derive(Deserialize, Serialize, JsonSchema)]
#[serde(untagged)]
enum WhereToLook {
    One(String),
    Many(Vec<String>),
}

pub(super) fn decode(
    tool: SeatRecordTool,
    input: &Value,
) -> Result<SeatRecordInput, SeatRecordRefusal> {
    use SeatRecordRefusal::*;

    let id = input["id"]
        .as_str()
        .filter(|id| !id.trim().is_empty())
        .ok_or(IdMissing)?;
    if optional::<bool>(input, "withdrawn")? == Some(true) {
        let reason = input["reason"]
            .as_str()
            .filter(|reason| !reason.trim().is_empty())
            .ok_or(ReasonMissing)?;
        return Ok(SeatRecordInput::Withdraw {
            item_id: id.to_owned(),
            reason: reason.to_owned(),
        });
    }

    let serialized = match tool {
        SeatRecordTool::Claim => serde_json::to_string(&claim(input, id)?),
        SeatRecordTool::Finding => serde_json::to_string(&finding(input, id)?),
    };
    let body_json = serialized.map_err(|_| item_invalid("item"))?;
    if !input["reason"].is_null() {
        return Err(ReasonWithoutWithdraw);
    }
    Ok(SeatRecordInput::Record {
        item_id: id.to_owned(),
        body_json,
    })
}

fn claim(input: &Value, id: &str) -> Result<VerdictClaim, SeatRecordRefusal> {
    let claim = VerdictClaim {
        id: id.to_owned(),
        statement: required(input, "statement")?,
        stance: required(input, "stance")?,
        target_claim_id: optional(input, "target_claim_id")?,
        confidence: required(input, "confidence")?,
        evidence_refs: required(input, "evidence_refs")?,
        contra_evidence_refs: required(input, "contra_evidence_refs")?,
    };
    if !(0.0..=1.0).contains(&claim.confidence) {
        return Err(item_invalid("confidence"));
    }
    Ok(claim)
}

fn finding(input: &Value, id: &str) -> Result<SpecFinding, SeatRecordRefusal> {
    // Validate required fields before using the shared finding decoder, whose
    // submitted-reply defaults would otherwise hide omissions in a record call.
    let finding: SpecFinding = serde_json::from_value(json!({
        "id": id,
        "category": required::<SpecFindingCategory>(input, "category")?,
        "section": optional::<String>(input, "section")?,
        "blocking": required::<bool>(input, "blocking")?,
        "detail": required::<String>(input, "detail")?,
        "question": optional::<String>(input, "question")?,
        "where": optional::<WhereToLook>(input, "where")?,
    }))
    .map_err(|_| item_invalid("item"))?;
    if finding.detail_is_missing() {
        return Err(item_invalid("detail"));
    }
    Ok(finding)
}

fn optional<T: DeserializeOwned>(
    input: &Value,
    field: &str,
) -> Result<Option<T>, SeatRecordRefusal> {
    Option::<T>::deserialize(&input[field]).map_err(|_| item_invalid(field))
}

fn required<T: DeserializeOwned>(input: &Value, field: &str) -> Result<T, SeatRecordRefusal> {
    optional(input, field)?.ok_or_else(|| item_invalid(field))
}

fn item_invalid(field: &str) -> SeatRecordRefusal {
    SeatRecordRefusal::ItemInvalid {
        field: field.into(),
    }
}
