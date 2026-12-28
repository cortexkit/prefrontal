//! `work.unsettled` lists delivered work items that have not been settled.
//! Basal's board-hygiene flows use it to nudge owners and set their own age
//! threshold.
//!
//! Rows use the waiting list's delivery classification without loading the
//! declaration details that only the waiting list and `work show` display.
//! The sink dispatcher checks the daemon-stamped install and revocations; Basal
//! checks the approved manifest and audience before calling. A flow run whose
//! route carries no agent (a global flow) sees the work of every agent. When the route is stamped
//! with an agent, only items whose launching session resolves to that live agent
//! are returned. Items without a single live owner are excluded.
//!
//! The owner filter is part of the list query, so pages hold only the stamped
//! agent's items and no other agent's item is read for context. A reply's list,
//! contexts and owners come from one read transaction.
//!
//! Prefrontal does not record when a delivery was first seen contained in the
//! integration ref, so replies never carry `merged_at_ms`; a reader that needs
//! a merged age measures from `delivered_at_ms` or from its own observations.
use crate::flow_sinks::{check_identity, decode, invalid, refuse, SinkError};
use prefrontal_core_store::flow_install::{FlowBoardStamp, FlowSinkAuthority};
use prefrontal_core_store::{AlfonsoCoreStore, BoardReviewContext, BoardReviewPage};
use serde::Deserialize;
use serde_json::{json, Value};

pub const OP: &str = "work.unsettled";
/// At most this many items per reply; `next_cursor` continues the list.
pub const PAGE_CAP: usize = 200;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    stamp: FlowBoardStamp,
    #[serde(default)]
    cursor: Option<String>,
}

fn storage_error(_: impl std::fmt::Display) -> SinkError {
    SinkError {
        code: "sink_store_failed",
        message: "The unsettled work list could not be read because of a storage error.".into(),
        detail: None,
    }
}

pub(crate) fn dispatch_with_authority(
    store: &AlfonsoCoreStore,
    principal: Option<&str>,
    params: Value,
    _now: i64,
    authority: FlowSinkAuthority<'_>,
) -> Result<Value, SinkError> {
    let request = admit(principal, params)?;
    let bad_cursor = || invalid("cursor", "use the next_cursor returned by work.unsettled");
    let cursor = crate::task_lifecycle::work_list::parse_waiting_cursor(request.cursor.as_deref())
        .map_err(|_| bad_cursor())?;
    let FlowSinkAuthority::Basal {
        agent_id: stamped, ..
    } = authority;
    let BoardReviewPage {
        executions,
        mut contexts,
    } = store
        .board_review_page(stamped, cursor, PAGE_CAP)
        .map_err(storage_error)?;
    let (rows, continuation) = crate::task_lifecycle::work_list::board_delivery_page(
        executions,
        cursor,
        PAGE_CAP,
        |task| contexts.get(task)?.context.launch_base.as_deref(),
    );
    let mut items = Vec::with_capacity(rows.len());
    for row in rows {
        // The store read the context of every row this page can list.
        let Some(BoardReviewContext { context, agent_id }) = contexts.remove(&row.task_id) else {
            continue;
        };
        let mut item = json!({
            "agent_id": agent_id,
            "item_id": row.item_id,
            "title": context.title,
            "delivery": row.delivery,
            "delivered_at_ms": row.terminal_at,
            "blocks": context
                .blocks
                .iter()
                .map(|(item_id, title)| json!({"item_id": item_id, "title": title}))
                .collect::<Vec<_>>(),
        });
        if let Some(merged_ref) = row.merged_ref {
            item["merged_ref"] = json!(merged_ref);
        }
        if let Some(campaign_id) = context.campaign_id {
            item["campaign_id"] = json!(campaign_id);
        }
        if context.unblocks > 0 {
            item["unblocks"] = json!(context.unblocks);
            item["unblocks_aliases"] = json!(context.unblocks_aliases);
        }
        items.push(item);
    }
    let mut reply = json!({ "items": items });
    if let Some(cursor) = continuation {
        reply["next_cursor"] = json!(cursor);
    }
    Ok(reply)
}

fn admit(principal: Option<&str>, params: Value) -> Result<Request, SinkError> {
    if principal != Some("reserved:basal") {
        return Err(refuse("sink_principal_refused"));
    }
    let request: Request = decode(params)?;
    check_identity("stamp.", &request.stamp.flow_id, request.stamp.flow_version)?;
    if request.cursor.as_ref().is_some_and(|cursor| {
        cursor.is_empty() || cursor.len() > 256 || cursor.chars().any(char::is_control)
    }) {
        return Err(invalid(
            "cursor",
            "use the next_cursor returned by work.unsettled",
        ));
    }
    Ok(request)
}

#[cfg(test)]
#[path = "work_unsettled_tests.rs"]
mod tests;
