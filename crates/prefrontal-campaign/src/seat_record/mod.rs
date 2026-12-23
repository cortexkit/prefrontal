//! Record claims and findings on the current seat attempt without settling it.

mod input;
pub(crate) mod merge;

use prefrontal_base::llm_runner_consumer::service_items::transcript_lookup_session;
use prefrontal_base::structured_output::schema_for;
use prefrontal_core::consult::store::ConsultStoreResult;
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::{json, Value};

pub use input::{RecordClaimInput, RecordFindingInput};
pub use prefrontal_core_store::{SeatRecordAck, SeatRecordRefusal, SeatRecordTool};

const CLAIM_DESCRIPTION: &str = "Record one claim. Call it in the response where you checked the claim's evidence, then end that response and take the next point in a new one: a call is saved only when its response finishes, so claims held back for one long response are lost if it is cut off. Recording the same id again replaces it; withdrawn: true with a reason retracts it. At harvest every recorded claim you haven't withdrawn joins your verdict, and a claim with the same id in your submit_result replaces the recorded one. submit_result is still your last step.";

const FINDING_DESCRIPTION: &str = "Record one finding. Call it in the response where you checked it against the draft and the code, then end that response and take the next point in a new one: a call is saved only when its response finishes, so findings held back for one long response are lost if it is cut off. Recording the same id again replaces it; withdrawn: true with a reason retracts it. At harvest every recorded finding you haven't withdrawn joins your review, and a finding with the same id in your submit_result replaces the recorded one. submit_result is still your last step.";

const SHARED_FIELDS: &[(&str, &str)] = &[
    ("id", "Your id for this item, unique within your reply. Reuse it to replace or withdraw the item."),
    ("withdrawn", "true to retract the item with this id. Send only id, withdrawn and reason; every other field null."),
    ("reason", "Why you withdraw the item. Required with withdrawn: true; null otherwise."),
];

const CLAIM_FIELDS: &[(&str, &str)] = &[
    ("statement", "The claim, in one or two sentences."),
    (
        "stance",
        "Your stance on the question, or on target_claim_id when you answer another claim.",
    ),
    (
        "target_claim_id",
        "The id of the claim this one refines or rejects; null otherwise.",
    ),
    ("confidence", "How sure you are, from 0.0 to 1.0."),
    (
        "evidence_refs",
        "Ids of the evidence units that support the claim.",
    ),
    (
        "contra_evidence_refs",
        "Ids of the evidence units that cut against it; [] when none.",
    ),
];

const FINDING_FIELDS: &[(&str, &str)] = &[
    (
        "category",
        "The kind of problem, as in your submit_result findings.",
    ),
    ("section", "The draft section the finding is about."),
    (
        "blocking",
        "true when the spec can't be built correctly until this is resolved.",
    ),
    (
        "detail",
        "What is wrong and why, with the evidence you checked.",
    ),
    (
        "question",
        "The question the owner must answer to resolve it, or null.",
    ),
    (
        "where",
        "Where in the repository the answer or the problem is: one path or several, or null.",
    ),
];

pub fn seat_record_tool_declaration(tool: SeatRecordTool) -> Value {
    let (mut schema, description, fields) = match tool {
        SeatRecordTool::Claim => (
            schema_for::<RecordClaimInput>(),
            CLAIM_DESCRIPTION,
            CLAIM_FIELDS,
        ),
        SeatRecordTool::Finding => (
            schema_for::<RecordFindingInput>(),
            FINDING_DESCRIPTION,
            FINDING_FIELDS,
        ),
    };
    if let Some(properties) = schema["properties"].as_object_mut() {
        for (name, text) in SHARED_FIELDS.iter().chain(fields) {
            if let Some(field) = properties.get_mut(*name) {
                field["description"] = json!(text);
            }
        }
    }
    json!({
        "name": tool.tool_name(),
        "module": prefrontal_core::MODULE_ID,
        "description": description,
        "input_schema": schema,
    })
}

/// Bind recording to the daemon-attested session, not to an identifier in the payload.
pub fn record_seat_item(
    store: &AlfonsoCoreStore,
    session: &str,
    tool: SeatRecordTool,
    input: &Value,
    now_ms: i64,
) -> ConsultStoreResult<Result<SeatRecordAck, SeatRecordRefusal>> {
    store.record_seat_item_by_session(transcript_lookup_session(session), tool, now_ms, || {
        input::decode(tool, input)
    })
}

#[cfg(test)]
mod tests;
