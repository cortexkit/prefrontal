use super::{basal_authority::FlowIdentity, run_blocking, SinkError};
use crate::flow_approvals::RevokedInstalls;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use prefrontal_core_store::{
    reports_check_in::{Revisions, Snapshot},
    AlfonsoCoreStore,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::sync::Arc;
use subc_protocol::scope::ScopeStamp;

const MAX_REPLY_BYTES: usize = 64 * 1024;
const CURSOR_VERSION: u8 = 1;
const LISTS: [&str; 4] = ["changed", "overdue", "blocked", "asks_to_person"];

#[derive(Serialize, Deserialize)]
struct Cursor {
    version: u8,
    supervisor: String,
    boards: Revisions,
}

fn refusal(code: &'static str, message: &str) -> SinkError {
    SinkError {
        code,
        message: message.into(),
        detail: None,
    }
}

pub fn not_permitted() -> SinkError {
    refusal(
        "not_permitted",
        "Only a Fonso's own automation can read its direct reports for the check-in.",
    )
}

pub fn unavailable() -> SinkError {
    refusal(
        "unavailable",
        "The direct reports couldn't be read right now. The next run tries again.",
    )
}

pub fn require_scope(principal: Option<&str>, scope: Option<&ScopeStamp>) -> Result<(), SinkError> {
    identity(principal, scope).map(|_| ())
}

fn identity(
    principal: Option<&str>,
    scope: Option<&ScopeStamp>,
) -> Result<FlowIdentity, SinkError> {
    if principal != Some(crate::flow_relay::BASAL_PRINCIPAL) {
        return Err(not_permitted());
    }
    let (identity, _, _) = FlowIdentity::from_stamp(scope).map_err(|_| not_permitted())?;
    if !identity.basal_owned_scope || identity.agent_id.as_deref().is_none_or(str::is_empty) {
        return Err(not_permitted());
    }
    Ok(identity)
}

pub(super) async fn dispatch(
    store: &Arc<AlfonsoCoreStore>,
    principal: Option<&str>,
    params: Value,
    now: u64,
    revocations: Option<Arc<RevokedInstalls>>,
    scope: Option<&ScopeStamp>,
) -> Result<Value, SinkError> {
    let identity = identity(principal, scope)?;
    let revocations = revocations.ok_or_else(unavailable)?;
    let store = Arc::clone(store);
    run_blocking(move || {
        identity
            .with_authority(&revocations, false, |authority| {
                let prefrontal_core_store::flow_install::FlowSinkAuthority::Basal {
                    agent_id, ..
                } = authority;
                let supervisor = agent_id.ok_or_else(not_permitted)?;
                let cursor =
                    request_cursor(&params)?.and_then(|encoded| decode_cursor(encoded, supervisor));
                let snapshot = store
                    .reports_check_in_snapshot(
                        supervisor,
                        cursor.as_ref().map(|cursor| &cursor.boards),
                        now.min(i64::MAX as u64) as i64,
                    )
                    .map_err(|_| unavailable())?;
                render(supervisor, snapshot)
            })
            .map_err(|error| match error.code {
                "sink_install_revoked" => not_permitted(),
                "sink_store_failed" => unavailable(),
                _ => error,
            })
    })
    .await
    .map_err(|error| {
        if error.code == "sink_store_failed" {
            unavailable()
        } else {
            error
        }
    })
}

fn request_cursor(params: &Value) -> Result<Option<&str>, SinkError> {
    match params.as_object() {
        Some(object) if object.is_empty() => Ok(None),
        Some(object) if object.len() == 1 => {
            if let Some(cursor) = object.get("cursor").and_then(Value::as_str) {
                return Ok(Some(cursor));
            }
            Err(invalid_request())
        }
        _ => Err(invalid_request()),
    }
}

fn invalid_request() -> SinkError {
    refusal(
        "request_invalid",
        "Send no fields, or only `cursor` (a string from the previous reply).",
    )
}

fn decode_cursor(encoded: &str, supervisor: &str) -> Option<Cursor> {
    if encoded.len() >= MAX_REPLY_BYTES {
        return None;
    }
    let cursor: Cursor = serde_json::from_slice(&URL_SAFE_NO_PAD.decode(encoded).ok()?).ok()?;
    (cursor.version == CURSOR_VERSION && cursor.supervisor == supervisor).then_some(cursor)
}

fn render(supervisor: &str, snapshot: Snapshot) -> Result<Value, SinkError> {
    let cursor = Cursor {
        version: CURSOR_VERSION,
        supervisor: supervisor.into(),
        boards: snapshot.revisions,
    };
    let cursor = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&cursor).map_err(|_| unavailable())?);
    let mut reply = json!({"cursor": cursor, "reset": snapshot.reset, "reports": snapshot.reports});
    if json_len(&reply) < MAX_REPLY_BYTES {
        return Ok(reply);
    }

    // Reserve room for every report's metadata and counts, including the ones
    // after the last report whose rows fit.
    let reports = reply["reports"]
        .as_array_mut()
        .expect("reports is an array");
    let saved: Vec<_> = reports
        .iter_mut()
        .map(|report| {
            LISTS.map(|key| {
                let rows = std::mem::replace(&mut report[key], json!([]));
                let Value::Array(rows) = rows else {
                    unreachable!("report rows are an array")
                };
                let count = report["omitted"][key].as_u64().expect("omitted is a count");
                report["omitted"][key] = json!(count + rows.len() as u64);
                rows
            })
        })
        .collect();
    let minimum = json_len(&reply);
    let Some(mut remaining) = (MAX_REPLY_BYTES - 1).checked_sub(minimum) else {
        let mut error = refusal(
            "too_many_reports",
            "This Fonso has too many direct reports to fit one check-in reply, even as counts only.",
        );
        error.detail = Some(json!({"report_count": saved.len()}));
        return Err(error);
    };
    let reports = reply["reports"]
        .as_array_mut()
        .expect("reports is an array");
    'reports: for (report, lists) in reports.iter_mut().zip(saved) {
        let mut size = json_len(report);
        for (key, rows) in LISTS.into_iter().zip(lists) {
            for row in rows {
                let count = report["omitted"][key].as_u64().expect("omitted is a count");
                report["omitted"][key] = json!(count - 1);
                report[key]
                    .as_array_mut()
                    .expect("report rows are an array")
                    .push(row);
                let new_size = json_len(report);
                let Some(left) = remaining.checked_sub(new_size - size) else {
                    report[key]
                        .as_array_mut()
                        .expect("report rows are an array")
                        .pop();
                    report["omitted"][key] = json!(count);
                    break 'reports;
                };
                remaining = left;
                size = new_size;
            }
        }
    }
    Ok(reply)
}

fn json_len(json: &Value) -> usize {
    json.to_string().len()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reports_check_in_refuses_a_counts_only_roster_that_cannot_fit() {
        let reports = (0..1000)
            .map(|n| {
                json!({
                    "agent_id":format!("agent_{n}"),"name":format!("Report {n:04}"),
                    "changed":[],"overdue":[],"blocked":[],"asks_to_person":[],
                    "omitted":{"changed":0,"overdue":0,"blocked":0,"asks_to_person":0},
                })
            })
            .collect();
        let error = render(
            "agent_supervisor",
            Snapshot {
                revisions: Revisions::new(),
                reset: true,
                reports,
            },
        )
        .unwrap_err();
        assert_eq!(error.code, "too_many_reports");
        assert_eq!(error.detail, Some(json!({"report_count":1000})));
    }
}
