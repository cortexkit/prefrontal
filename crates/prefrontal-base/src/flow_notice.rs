//! Approved Basal flows share notify's validation, durable replay and limits.
use crate::flow_sinks::{check_identity, decode, refuse, SinkError};
use prefrontal_core_store::{
    flow_install::{FlowBoardStamp, FlowSinkAuthority},
    AlfonsoCoreStore,
};
use serde::Deserialize;
use serde_json::{json, Value};

pub const SEND: &str = "sink.notice.send";
pub const RESOLVE: &str = "sink.notice.resolve";

pub fn handles(method: &str) -> bool {
    matches!(method, SEND | RESOLVE)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Send {
    stamp: FlowBoardStamp,
    title: String,
    body: Option<String>,
    severity: String,
    key: String,
    client_id: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Resolve {
    stamp: FlowBoardStamp,
    key: String,
    resolution: Option<String>,
    client_id: String,
}

pub(crate) fn dispatch_with_authority(
    store: &AlfonsoCoreStore,
    principal: Option<&str>,
    method: &str,
    params: Value,
    now: i64,
    authority: FlowSinkAuthority<'_>,
) -> Result<Value, SinkError> {
    if principal != Some(crate::flow_relay::BASAL_PRINCIPAL) {
        return Err(error("sink_principal_refused"));
    }
    let (stamp, key, client_id, severity, resolution, args) = match method {
        SEND => {
            let r: Send = decode(params)?;
            let mut args = json!({"title":r.title,"severity":r.severity,"key":r.key});
            if let Some(body) = r.body {
                args["body"] = json!(body);
            }
            (r.stamp, r.key, r.client_id, Some(r.severity), None, args)
        }
        RESOLVE => {
            let r: Resolve = decode(params)?;
            if r.resolution
                .as_deref()
                .is_some_and(|r| !crate::notify::one_line(r, 120, true))
            {
                return Err(error("notice.resolution_invalid"));
            }
            (r.stamp, r.key, r.client_id, None, r.resolution, Value::Null)
        }
        _ => return Err(error("unknown_method")),
    };
    check_identity("stamp.", &stamp.flow_id, stamp.flow_version)?;
    if !crate::notify::valid_key(&key) {
        return Err(error("notice.key_invalid"));
    }
    if !(1..=128).contains(&client_id.len())
        || !client_id.bytes().all(|b| (0x20..=0x7e).contains(&b))
    {
        return Err(error("notice.client_id_invalid"));
    }
    store
        .commit_flow_notice_with_authority(
            &stamp,
            &client_id,
            severity.as_deref(),
            || crate::notify::content(&args),
            &key,
            resolution.as_deref(),
            || now,
            authority,
        )
        .map_err(SinkError::from)
}

pub fn error(code: &'static str) -> SinkError {
    let mut error = refuse(code);
    error.message = match code {
        "sink_principal_refused" => {
            "Flow notices are accepted only from Basal, which runs approved flows."
        }
        "unknown_method" => "Flow notices take sink.notice.send or sink.notice.resolve.",
        _ => crate::notify::refusal_message(code),
    }
    .into();
    error
}

/// One label builder keeps the app cards and phone summaries consistent.
pub fn sender_label(
    store: &AlfonsoCoreStore,
    flow: &str,
    subject: Option<&str>,
) -> Result<String, prefrontal_core_store::CoreStoreError> {
    let stored = if subject.is_none() {
        store.flow_notice_author(flow)?
    } else {
        None
    };
    let author = subject.or(stored.as_deref()).unwrap_or(flow);
    let author = store
        .get_agent_row(author)
        .map_err(|e| prefrontal_core_store::CoreStoreError::new(e.to_string()))?
        .map(|a| a.name)
        .unwrap_or_else(|| author.into());
    let name = store.flow_notice_name(flow)?.unwrap_or_else(|| flow.into());
    Ok(format!("{author} (flow: {name})"))
}
