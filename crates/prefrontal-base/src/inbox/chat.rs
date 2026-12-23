use prefrontal_core::wakes::render::sanitize_wake_value;
use prefrontal_core_store::{
    inbox::chat::{Delivery, Place, Sender, Source},
    AlfonsoCoreStore,
};
use serde_json::{json, Map, Value};
use subc_protocol::ErrorBody;

pub const OP: &str = "chat.deliver";
const CAPABILITY: &str = "chat-gateway/v1";
const MAX_TEXT_BYTES: usize = 64 * 1024;

pub fn catalog_admits(module: &str, entries: &[Value]) -> bool {
    entries.iter().any(|entry| {
        entry["module_id"] == module
            && entry["first_party"] == true
            && entry["nonce_verified"] == true
            && entry["capabilities"]["provides"]
                .as_array()
                .is_some_and(|provides| provides.iter().any(|capability| capability == CAPABILITY))
    })
}

pub fn not_permitted() -> ErrorBody {
    ErrorBody::new(
        "not_permitted",
        "A verified first-party chat gateway route is required.",
    )
}

/// App rows and wake records share the same bounded, display-only source.
/// An opaque address cannot be shortened without changing its identity.
pub(super) fn display_source(source: &Value) -> Option<Value> {
    fn opaque(value: &Value) -> Option<&str> {
        value.as_str().filter(|value| {
            (1..=256).contains(&value.len())
                && value.bytes().all(|byte| (0x21..=0x7e).contains(&byte))
        })
    }
    fn label(value: &Value) -> Option<String> {
        let text = value.as_str()?.trim();
        let text = text
            .chars()
            .filter(|c| !c.is_control())
            .take(80)
            .collect::<String>();
        (!text.trim().is_empty()).then_some(text)
    }

    // A delivery that names an external room carries no platform channel id;
    // its room ref identifies the place instead.
    let id = match &source["place"]["id"] {
        Value::Null => &source["room"]["ref"],
        id => id,
    };
    let mut place = json!({
        "kind":opaque(&source["place"]["kind"])?, "id":opaque(id)?,
    });
    if let Some(name) = label(&source["place"]["name"]) {
        place["name"] = json!(name);
    }
    let mut sender = json!({"account_id":opaque(&source["sender"]["account_id"])?});
    for field in ["name", "handle"] {
        if let Some(text) = label(&source["sender"][field]) {
            sender[field] = json!(text);
        }
    }
    let mut display = json!({
        "platform":opaque(&source["platform"])?, "place":place,
        "sender":sender, "turn_id":opaque(&source["turn_id"])?,
    });
    if let Some(thread) = source.get("thread_id") {
        display["thread_id"] = json!(opaque(thread)?);
    }
    Some(display)
}

fn detail(code: &str, message: &str, value: Value) -> ErrorBody {
    let mut error = ErrorBody::new(code, message);
    error.detail = Some(value);
    error
}

pub(super) fn invalid(field: &str) -> ErrorBody {
    detail(
        "request_invalid",
        "A chat delivery field is missing or invalid.",
        json!({"field": field}),
    )
}

fn unavailable() -> ErrorBody {
    ErrorBody::new(
        "unavailable",
        "Core could not store the chat message. Retry later.",
    )
}

fn fields<'a>(
    value: &'a Value,
    path: &str,
    allowed: &[&str],
) -> Result<&'a Map<String, Value>, ErrorBody> {
    let object = value.as_object().ok_or_else(|| invalid(path))?;
    if let Some(key) = object.keys().find(|key| !allowed.contains(&key.as_str())) {
        return Err(invalid(&if path == "params" {
            key.clone()
        } else {
            format!("{path}.{key}")
        }));
    }
    Ok(object)
}

fn required<'a>(value: &'a Value, field: &str) -> Result<&'a str, ErrorBody> {
    value
        .as_str()
        .filter(|text| !text.is_empty())
        .ok_or_else(|| invalid(field))
}

fn optional(value: Option<&Value>, field: &str) -> Result<Option<String>, ErrorBody> {
    match value {
        None | Some(Value::Null) => Ok(None),
        Some(value) => value
            .as_str()
            .map(|text| Some(text.to_owned()))
            .ok_or_else(|| invalid(field)),
    }
}

fn request(params: &Value) -> Result<(&str, Source, &str), ErrorBody> {
    let root = fields(
        params,
        "params",
        &[
            "agent_id",
            "turn_id",
            "platform",
            "place",
            "thread_id",
            "sender",
            "text",
            "sent_at_ms",
            "room",
            "message",
        ],
    )?;
    // Chat Bots sends the external room and message refs together, and then
    // keeps the platform's channel id to itself, so `place.id` is absent.
    let (room, message) = super::chat_room::refs(root)?;
    let agent_id = required(&params["agent_id"], "agent_id")?;
    let turn_id = required(&params["turn_id"], "turn_id")?;
    let platform = required(&params["platform"], "platform")?;
    if platform.len() > 32
        || !platform.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'-' | b'_')
        })
    {
        return Err(invalid("platform"));
    }
    let place = fields(&params["place"], "place", &["kind", "id", "name"])?;
    let kind = required(&params["place"]["kind"], "place.kind")?;
    if !matches!(kind, "channel" | "direct" | "group") {
        return Err(invalid("place.kind"));
    }
    let id = if room.is_some() {
        optional(place.get("id"), "place.id")?
    } else {
        Some(required(&params["place"]["id"], "place.id")?.to_owned())
    };
    let sender = fields(
        &params["sender"],
        "sender",
        &["account_id", "name", "handle"],
    )?;
    let account_id = required(&params["sender"]["account_id"], "sender.account_id")?;
    let text = params["text"]
        .as_str()
        .filter(|text| text.len() <= MAX_TEXT_BYTES)
        .ok_or_else(|| invalid("text"))?;
    let sent_at_ms = params["sent_at_ms"]
        .as_u64()
        .ok_or_else(|| invalid("sent_at_ms"))?;
    Ok((
        agent_id,
        Source {
            platform: platform.into(),
            place: Place {
                kind: kind.into(),
                id,
                name: optional(place.get("name"), "place.name")?,
            },
            thread_id: optional(root.get("thread_id"), "thread_id")?,
            sender: Sender {
                account_id: account_id.into(),
                name: optional(sender.get("name"), "sender.name")?,
                handle: optional(sender.get("handle"), "sender.handle")?,
            },
            turn_id: turn_id.into(),
            sent_at_ms,
            room,
            message,
        },
        text,
    ))
}

fn render(source: &Source, text: &str) -> String {
    let who = source
        .sender
        .name
        .as_deref()
        .filter(|s| !s.is_empty())
        .or(source.sender.handle.as_deref().filter(|s| !s.is_empty()))
        .unwrap_or("a linked member");
    let place = source
        .place
        .name
        .as_deref()
        .filter(|s| !s.is_empty())
        .unwrap_or(&source.place.kind);
    let text = text
        .replace("\r\n", "\n")
        .replace('\r', "\n")
        .split('\n')
        .map(|line| sanitize_wake_value(line).replace('»', "›"))
        .collect::<Vec<_>>()
        .join("\n  ");
    let turn_id = serde_json::to_string(&source.turn_id)
        .expect("a string serializes as JSON")
        .replace('<', "\\u003c");
    super::render::neutralize(&format!(
        "Chat message from {} on {}, in {}: «{text}». To answer in that chat, call chat_reply(intent_id={turn_id}, text=…); a plain reply doesn't reach it.",
        sanitize_wake_value(who), source.platform, sanitize_wake_value(place),
    ))
}

/// The gateway is the module id from a route that already passed admission.
pub fn deliver(
    store: &AlfonsoCoreStore,
    gateway: &str,
    params: &Value,
    request_hash: &[u8; 32],
    now: i64,
) -> Result<Value, ErrorBody> {
    let (agent_id, source, text) = request(params)?;
    let outcome = match source.room.as_ref().map(|room| room.kind.as_str()) {
        Some("direct") => store.deliver_chat_direct(
            gateway,
            agent_id,
            &source,
            request_hash,
            &super::chat_room::direct_message(&source, text),
            |pmid| super::chat_room::render_direct(&source, text, pmid),
            now,
        ),
        Some(_) => store.deliver_chat_message(
            gateway,
            agent_id,
            &source,
            request_hash,
            &super::chat_room::render_channel(&source, text),
            now,
        ),
        None => store.deliver_chat_message(
            gateway,
            agent_id,
            &source,
            request_hash,
            &render(&source, text),
            now,
        ),
    };
    let outcome = outcome.map_err(|error| {
        tracing::warn!(%error, "storing a chat delivery failed");
        unavailable()
    })?;
    match outcome {
        Delivery::Accepted { item_id, duplicate } => {
            Ok(json!({"item_id":item_id,"duplicate":duplicate}))
        }
        Delivery::Conflict { item_id } => Err(detail(
            "turn_conflict",
            "This turn id was already used for a different request.",
            json!({"item_id":item_id}),
        )),
        Delivery::AgentUnknown => Err(ErrorBody::new(
            "agent_unknown",
            "There is no agent with this id.",
        )),
        Delivery::AgentGone => Err(ErrorBody::new(
            "agent_gone",
            "This agent was retired or archived.",
        )),
        Delivery::AgentMerged { into } => Err(detail(
            "agent_merged",
            "This agent's identity moved to another id.",
            json!({"into":into}),
        )),
    }
}

pub fn refresh_agent<'a>(gateway: &str, params: &'a Value) -> Result<&'a str, ErrorBody> {
    params
        .as_object()
        .filter(|fields| fields.len() == 2 && params["refetch"] == gateway)
        .and_then(|_| params["agent_id"].as_str())
        .filter(|id| !id.is_empty())
        .ok_or_else(|| {
            ErrorBody::new(
                "not_permitted",
                "A chat gateway can only refetch its own tools for one agent.",
            )
        })
}
