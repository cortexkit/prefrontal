//! The waits a campaign's view lists beside the plan's own dependencies.

use super::*;

/// The waits of a campaign that has its slices.
pub(super) fn add_waits(
    view: &mut Value,
    store: &SharedStore,
    campaign_id: &str,
    items: &[prefrontal_core::work_graph::types::CampaignWorkItem],
) -> Result<(), OpError> {
    add_open_questions(view, store, campaign_id)?;
    add_fence_waits(view, store, campaign_id, items)
}

/// Every question the campaign's owner hasn't answered, newest first. Several can be
/// open at once, and each is answered by its own id then. The row of a slice that a
/// check before its dispatch holds back names the question, because nothing else in
/// the graph says why the slice doesn't start.
pub(super) fn add_open_questions(
    view: &mut Value,
    store: &SharedStore,
    campaign_id: &str,
) -> Result<(), OpError> {
    let asks = store
        .list_pending_consult_owner_asks(campaign_id)
        .map_err(|e| store_err(e.to_string()))?;
    if asks.is_empty() {
        return Ok(());
    }
    for row in view["rows"].as_array_mut().into_iter().flatten() {
        let hold = asks.iter().find(|ask| {
            ask.task_id.as_deref() == row["id"].as_str()
                && ask.request_id.starts_with("spec-dispatch-check-")
        });
        if let Some(ask) = hold {
            row["waitsForAnswer"] = json!(ask.request_id);
        }
    }
    if view["specDetail"].is_null() {
        view["specDetail"] = json!({ "consultId": campaign_id });
    }
    view["specDetail"]["pendingAsks"] = to_value(asks)?;
    Ok(())
}

/// Waits mint added because fences overlap are listed separately from the plan's own
/// dependencies, in slice order, so the owner can tell them apart and drop them with
/// work(action="unblock").
fn add_fence_waits(
    view: &mut Value,
    store: &SharedStore,
    campaign_id: &str,
    items: &[prefrontal_core::work_graph::types::CampaignWorkItem],
) -> Result<(), OpError> {
    let slice_ordinal = |item_id: &str| {
        items
            .iter()
            .find(|entry| entry.item.id == item_id)
            .and_then(|entry| {
                let role = entry.campaign_role.as_deref()?;
                let ordinal = role.strip_prefix('s')?.parse::<usize>().ok()?;
                Some((ordinal, role.to_string()))
            })
    };
    let mut fence_waits = store
        .live_fence_waits_for_campaign(campaign_id)
        .map_err(|e| store_err(e.to_string()))?
        .into_iter()
        .filter_map(|wait| {
            let (later, slice) = slice_ordinal(&wait.to_id)?;
            let (earlier, waits_for) = slice_ordinal(&wait.from_id)?;
            Some((
                later,
                earlier,
                json!({
                    "slice": slice,
                    "waitsFor": waits_for,
                    "sharedPaths": wait.shared_paths,
                }),
            ))
        })
        .collect::<Vec<_>>();
    fence_waits.sort_by_key(|(later, earlier, _)| (*later, *earlier));
    if !fence_waits.is_empty() {
        view["fenceWaits"] =
            Value::Array(fence_waits.into_iter().map(|(_, _, wait)| wait).collect());
    }
    Ok(())
}
