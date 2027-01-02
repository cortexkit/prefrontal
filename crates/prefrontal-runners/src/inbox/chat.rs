pub use crate::catalog_follower::chat_gateway::catalog_admits;
use prefrontal_core::wakes::render::sanitize_wake_value;
use prefrontal_core_store::{
    inbox::chat::{Delivery, Place, Sender, SenderRole, Source},
    AlfonsoCoreStore,
};
use serde_json::{json, Map, Value};
use subc_protocol::ErrorBody;

use super::chat_room::{Body, Quoted};

pub const OP: &str = "chat.deliver";
/// Takes back what a sender wrote before the person took their role away.
pub const REVOKE_OP: &str = "chat.revoke";
pub const REVOKE_CAPABILITY: &str = "chat-revoke/v1";
/// `chat.deliver` takes `sender.role` with `sender.ref`, and `quoted`.
pub const SENDER_ROLE_CAPABILITY: &str = "chat-sender-role/v1";

/// Whether `method` is one of the calls that only Chat Bots may make.
pub fn is_op(method: &str) -> bool {
    [OP, REVOKE_OP].contains(&method)
}

const MAX_TEXT_BYTES: usize = 64 * 1024;
const MAX_QUOTED: usize = 20;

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
    // The wake contract knows no role here and refuses the whole record with one.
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

fn reference(id: &str, path: &str) -> Result<(), ErrorBody> {
    let valid = id.len() <= 256 && id.bytes().all(|byte| (0x21..=0x7e).contains(&byte));
    valid.then_some(()).ok_or_else(|| invalid(path))
}

/// Chat Bots names a sender by a role and an opaque id from its own list. Older versions name
/// the linked account instead, which never says that the sender is the person themselves.
fn sender(params: &Value) -> Result<Sender, ErrorBody> {
    let with_role = params["sender"].get("role").is_some() || params["sender"].get("ref").is_some();
    let (identity, allowed): (_, &[&str]) = if with_role {
        ("ref", &["role", "ref", "name", "handle"])
    } else {
        ("account_id", &["account_id", "name", "handle"])
    };
    let sender = fields(&params["sender"], "sender", allowed)?;
    let path = format!("sender.{identity}");
    let id = required(&params["sender"][identity], &path)?;
    let role = if with_role {
        reference(id, &path)?;
        Some(
            serde_json::from_value::<SenderRole>(params["sender"]["role"].clone())
                .map_err(|_| invalid("sender.role"))?,
        )
    } else {
        None
    };
    Ok(Sender {
        account_id: id.into(),
        role,
        name: optional(sender.get("name"), "sender.name")?,
        handle: optional(sender.get("handle"), "sender.handle")?,
    })
}

fn quoted(value: Option<&Value>) -> Result<Vec<Quoted>, ErrorBody> {
    let Some(value) = value.filter(|value| !value.is_null()) else {
        return Ok(Vec::new());
    };
    value
        .as_array()
        .filter(|rows| rows.len() <= MAX_QUOTED)
        .ok_or_else(|| invalid("quoted"))?
        .iter()
        .map(|row| {
            let row = fields(row, "quoted", &["text", "from"])?;
            Ok(Quoted {
                text: required(row.get("text").unwrap_or(&Value::Null), "quoted.text")?.to_owned(),
                from: optional(row.get("from"), "quoted.from")?,
            })
        })
        .collect()
}

fn request(params: &Value) -> Result<(&str, Source, Body<'_>), ErrorBody> {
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
            "quoted",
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
    let sender = sender(params)?;
    // A role is only for messages with an external room's refs: the older wake has no words for
    // it, nor for quoted text.
    if sender.role.is_some() && room.is_none() {
        return Err(invalid("room"));
    }
    if sender.role.is_none() && root.contains_key("quoted") {
        return Err(invalid("quoted"));
    }
    let quoted = quoted(root.get("quoted"))?;
    let text = params["text"]
        .as_str()
        .filter(|text| {
            let all = quoted.iter().map(|row| row.text.len()).sum::<usize>() + text.len();
            all <= MAX_TEXT_BYTES && (sender.role.is_none() || all > 0)
        })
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
            sender,
            turn_id: turn_id.into(),
            sent_at_ms,
            room,
            message,
        },
        Body { text, quoted },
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

/// Drop every message of one sender that no Fonso has started on. Like `deliver`, it answers
/// only for the gateway's own senders, and repeating it is harmless.
pub fn revoke(
    store: &AlfonsoCoreStore,
    gateway: &str,
    params: &Value,
    now: i64,
) -> Result<Value, ErrorBody> {
    fields(params, "params", &["ref"])?;
    let sender = required(&params["ref"], "ref")?;
    reference(sender, "ref")?;
    let revocation = store
        .revoke_chat_sender(gateway, sender, now)
        .map_err(|error| {
            tracing::warn!(%error, "taking a chat sender's messages back failed");
            unavailable()
        })?
        .ok_or_else(unavailable)?;
    Ok(json!(revocation))
}

/// The gateway is the module id from a route that already passed admission.
pub fn deliver(
    store: &AlfonsoCoreStore,
    gateway: &str,
    params: &Value,
    request_hash: &[u8; 32],
    now: i64,
) -> Result<Value, ErrorBody> {
    let (agent_id, source, body) = request(params)?;
    let outcome = match source.room.as_ref().map(|room| room.kind.as_str()) {
        Some("direct") => store.deliver_chat_direct(
            gateway,
            agent_id,
            &source,
            request_hash,
            &super::chat_room::direct_message(&source, &body),
            |pmid| super::chat_room::render_direct(&source, &body, pmid),
            now,
        ),
        Some(_) => store.deliver_chat_message(
            gateway,
            agent_id,
            &source,
            request_hash,
            &super::chat_room::render_channel(&source, &body),
            body.text,
            now,
        ),
        None => store.deliver_chat_message(
            gateway,
            agent_id,
            &source,
            request_hash,
            &render(&source, body.text),
            body.text,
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
        Delivery::AgentElsewhere {
            computer,
            agent_name,
        } => Err(detail(
            "agent_elsewhere",
            "This Fonso lives on another computer now, and can't answer this bot from there.",
            json!({"computer":computer,"agent_name":agent_name}),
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
