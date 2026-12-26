//! Module notices use daemon-attested management principals, never request fields.

use prefrontal_core_store::{user_notice::UserNoticeSender, AlfonsoCoreStore};
use serde_json::Value;
use subc_protocol::ErrorBody;

pub const POST: &str = "notice.post";
pub const RESOLVE: &str = "notice.resolve";

// Keep admission and human-readable attribution together as more callers join.
const SENDERS: &[(&str, &str)] = &[
    ("reserved:callosum", "Connected Devices"),
    // Reports the operating system's own permission windows, which concern the
    // whole installation and not this module.
    ("reserved:cerebellum", "CortexKit"),
    ("reserved:claustrum", "Credential Vault"),
    ("reserved:insula", "Usage Limits"),
];

pub fn handles(method: &str) -> bool {
    matches!(method, POST | RESOLVE)
}

pub fn sender_label(principal: &str) -> &'static str {
    SENDERS
        .iter()
        .find(|(id, _)| *id == principal)
        .map(|(_, name)| *name)
        // A stored notice can outlive its sender's entry in the list above.
        .unwrap_or("A CortexKit module")
}

fn refusal(code: &str) -> ErrorBody {
    let message = match code {
        "notice.module_principal_refused" => {
            "Only modules that core lists for user notices may call notice.post and notice.resolve. Core takes the module from the daemon's route stamp, and this route's module isn't listed. Nothing was sent or changed."
        }
        "invalid_request" => "notice.post takes title, severity and optional body, key and client_id. notice.resolve takes key and optional resolution. The request had another field or wasn't an object. Nothing was sent or changed.",
        "store_error" => "Core couldn't save the notice. Nothing was sent or changed. Retry the same request; a client_id makes a repeated post safe.",
        // The module wire names these fields differently from the notify tool.
        "notice.client_id_invalid" => "client_id must be 1 to 128 printable ASCII characters.",
        "notice.not_found" => "This module has no notice with that key, or the notice has expired. Nothing was changed.",
        "notice.target_missing" => "notice.resolve needs the notice's key.",
        _ => crate::notify::refusal_message(code),
    };
    ErrorBody::new(code, message)
}

pub fn dispatch(
    store: &AlfonsoCoreStore,
    principal: Option<&str>,
    method: &str,
    mut params: Value,
    now: i64,
) -> Result<Value, ErrorBody> {
    let principal = principal
        .filter(|principal| SENDERS.iter().any(|(id, _)| id == principal))
        .ok_or_else(|| refusal("notice.module_principal_refused"))?;
    let allowed: &[&str] = match method {
        POST => &["title", "severity", "body", "key", "client_id"],
        RESOLVE => &["key", "resolution"],
        _ => return Err(refusal("invalid_request")),
    };
    let object = params
        .as_object_mut()
        .filter(|object| object.keys().all(|key| allowed.contains(&key.as_str())))
        .ok_or_else(|| refusal("invalid_request"))?;
    if let Some(client_id) = object.remove("client_id") {
        object.insert("clientId".into(), client_id);
    }
    let sender = UserNoticeSender {
        kind: "module",
        id: principal,
        subject_agent_id: None,
    };
    match method {
        POST => {
            let client_id = crate::notify::client_id(&params).map_err(|e| refusal(&e.code))?;
            let reply = store
                .send_user_notice(
                    &sender,
                    client_id,
                    || {
                        if params.get("severity").is_none_or(Value::is_null) {
                            return Err("notice.severity_invalid");
                        }
                        crate::notify::content(&params)
                    },
                    || now,
                )
                .map_err(|_| refusal("store_error"))?
                .map_err(refusal)?;
            Ok(serde_json::to_value(reply).expect("notice reply serializes"))
        }
        RESOLVE => {
            let (key, id, resolution) =
                crate::notify::resolve_arguments(&params).map_err(|e| refusal(&e.code))?;
            let reply = store
                .resolve_user_notice(&sender, key, id, resolution, || now)
                .map_err(|_| refusal("store_error"))?
                .ok_or_else(|| refusal("notice.not_found"))?;
            Ok(serde_json::to_value(reply).expect("notice reply serializes"))
        }
        _ => unreachable!(),
    }
}
