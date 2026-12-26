//! `voice.call_deliver`: a module hands over the words of a finished voice call.

use cortexkit_role_tool_display::NoticeRecordRef;
use prefrontal_core_store::{
    inbox::voice_call::{Call, Delivery},
    AlfonsoCoreStore,
};
use serde_json::{json, Value};
use subc_protocol::{
    manifest::{ManagementOperation, ManagementOperationKind},
    ErrorBody,
};

pub const OP: &str = "voice.call_deliver";
/// A module that sees this capability hands the words over here. Without it, it
/// sends them to the agent itself, once.
pub const CAPABILITY: &str = "voice-call-delivery/v1";

const MAX_TEXT_BYTES: usize = 80_000;
const MAX_ID_BYTES: usize = 128;

pub fn operation() -> ManagementOperation {
    ManagementOperation {
        name: OP.into(),
        kind: ManagementOperationKind::Mutate,
        description: None,
    }
}

pub fn not_permitted() -> ErrorBody {
    ErrorBody::new(
        "not_permitted",
        "Only a module on its own route can hand over a call.",
    )
}

fn invalid(field: &str) -> ErrorBody {
    let mut error = ErrorBody::new(
        "request_invalid",
        "A member of the request is missing or wrong.",
    );
    error.detail = Some(json!({"field": field}));
    error
}

fn id<'a>(params: &'a Value, field: &str, lowest: u8) -> Result<&'a str, ErrorBody> {
    params[field]
        .as_str()
        .filter(|id| {
            (1..=MAX_ID_BYTES).contains(&id.len())
                && id.bytes().all(|byte| (lowest..=b'~').contains(&byte))
        })
        .ok_or_else(|| invalid(field))
}

fn notice_record(module: &str, value: &Value) -> Result<Option<Value>, ErrorBody> {
    if value.is_null() {
        return Ok(None);
    }
    let record = value.as_object().ok_or_else(|| invalid("notice_record"))?;
    if let Some(key) = record
        .keys()
        .find(|key| !matches!(key.as_str(), "writer" | "id"))
    {
        return Err(invalid(&format!("notice_record.{key}")));
    }
    // A module can only point at a card it wrote itself.
    if value["writer"] != module {
        return Err(invalid("notice_record.writer"));
    }
    let id = value["id"]
        .as_str()
        .filter(|id| NoticeRecordRef::new(module, *id).check().is_ok())
        .ok_or_else(|| invalid("notice_record.id"))?;
    Ok(Some(json!({"writer": module, "id": id})))
}

fn request<'a>(module: &'a str, params: &'a Value) -> Result<Call<'a>, ErrorBody> {
    let members = params.as_object().ok_or_else(|| invalid("params"))?;
    if let Some(unknown) = members.keys().find(|key| {
        !matches!(
            key.as_str(),
            "agent_id" | "call_id" | "send_id" | "text" | "said_at_ms" | "notice_record"
        )
    }) {
        return Err(invalid(unknown));
    }
    Ok(Call {
        module,
        agent_id: params["agent_id"]
            .as_str()
            .filter(|id| !id.is_empty())
            .ok_or_else(|| invalid("agent_id"))?,
        // The same characters `head_reader.grant` accepts.
        call_id: id(params, "call_id", b'!')?,
        send_id: id(params, "send_id", b' ')?,
        text: params["text"]
            .as_str()
            .filter(|text| (1..=MAX_TEXT_BYTES).contains(&text.len()))
            .ok_or_else(|| invalid("text"))?,
        said_at_ms: params["said_at_ms"]
            .as_i64()
            .filter(|at| *at >= 0)
            .ok_or_else(|| invalid("said_at_ms"))?,
        notice_record: notice_record(module, &params["notice_record"])?,
    })
}

/// `module` is the module id of a verified route, never a member of the request.
pub fn deliver(
    store: &AlfonsoCoreStore,
    module: &str,
    params: &Value,
    now: i64,
) -> Result<Value, ErrorBody> {
    let reply = hand_over(store, module, params, now);
    if let Err(refusal) = &reply {
        // The module gives up after most refusals, and nobody else learns that
        // the words of this call won't arrive.
        tracing::warn!(
            module,
            agent_id = params["agent_id"].as_str().unwrap_or("-"),
            call_id = params["call_id"].as_str().unwrap_or("-"),
            code = %refusal.code,
            "the words of a voice call were refused"
        );
    }
    reply
}

fn hand_over(
    store: &AlfonsoCoreStore,
    module: &str,
    params: &Value,
    now: i64,
) -> Result<Value, ErrorBody> {
    let call = request(module, params)?;
    let outcome = store.deliver_voice_call(&call, now).map_err(|error| {
        tracing::warn!(%error, "storing the words of a voice call failed");
        ErrorBody::new(
            "unavailable",
            "Agent Coordination couldn't store the call. Try again.",
        )
    })?;
    let refuse = |code: &str, message: &str| Err(ErrorBody::new(code, message));
    match outcome {
        Delivery::Accepted { duplicate } => Ok(json!({"accepted": true, "duplicate": duplicate})),
        Delivery::Conflict => refuse(
            "voice_call_conflict",
            "This send_id was used before with another text.",
        ),
        Delivery::CallUnknown => refuse(
            "voice_call_unknown",
            "This module had no lease for this call with this agent.",
        ),
        Delivery::CallOver => refuse(
            "voice_call_over",
            "The call's lease ended more than 24 hours ago.",
        ),
        Delivery::AgentGone => refuse(
            "agent_gone",
            "This agent is retired, archived or merged into another one.",
        ),
    }
}
