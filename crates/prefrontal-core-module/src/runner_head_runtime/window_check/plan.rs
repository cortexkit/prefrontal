use crate::fetch_plan::{
    capability::REPOSITORY_READ,
    plan::{PlanItem, PlanSpec, ToolItem, AFT_PROVIDER},
    preflight::{PreflightPort, Preflighter},
};
use serde_json::Value;
use std::path::Path;
use subc_protocol::ErrorBody;

pub(super) const READ_PLAN_REFUSAL: &str =
    "The canary head has no plan: AFT's read-only toolset (the `reader` preset) didn't include its `read` tool, or AFT didn't answer. The check needs AFT running with that preset.";

/// The canary gets the read-only `reader` preset of the repository tool provider
/// and nothing that can post, message or write: its turn has to prove one tool
/// call works, nothing more.
pub(in super::super) async fn confine_plan<P: PreflightPort>(
    spec: &mut PlanSpec,
    preflighter: &Preflighter<P>,
    root: &Path,
) -> Result<(), ErrorBody> {
    let unavailable = || ErrorBody::new("window_canary_read_unavailable", READ_PLAN_REFUSAL);
    let item = PlanItem::new(AFT_PROVIDER, "reader", Value::Object(Default::default()));
    let manifest = preflighter
        .manifest(
            AFT_PROVIDER,
            root,
            item.preset.as_deref().unwrap_or(""),
            &item.params,
            false,
        )
        .await
        .map_err(|_| unavailable())?;
    if !manifest.tools.iter().any(|tool| {
        tool.name == "read" && tool.capabilities.iter().any(|tag| tag == REPOSITORY_READ)
    }) {
        return Err(unavailable());
    }
    spec.tool_items = vec![ToolItem {
        item,
        tools: manifest.tools,
    }];
    spec.tool_upfront.clear();
    spec.readers.clear();
    spec.closed_to_readers = true;
    spec.fork_callers.clear();
    spec.system_text_items
        .retain(|item| prefrontal_core::is_self(&item.provider));
    spec.compaction_item = None;
    spec.step_transform_items.clear();
    spec.senders
        .retain(|sender| prefrontal_core::is_self(&sender.module));
    spec.non_person = true;
    Ok(())
}

#[cfg(test)]
mod tests;
