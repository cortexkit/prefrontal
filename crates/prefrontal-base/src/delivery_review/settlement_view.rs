use serde_json::Value;

/// Name omitted content and its durable ref when a settlement did not integrate
/// the whole delivery. Fully integrated settlements need no extra block.
pub fn unintegrated_settlement_view(
    settlement: &prefrontal_core::work_graph::types::SettleWorkItemOutcome,
) -> Option<Value> {
    if !settlement.left_out.is_empty() || !settlement.merged_with_changes.is_empty() {
        return Some(serde_json::json!({
            "integration": partial_integration_description(&settlement.resolved_merged_ref, &settlement.merged_with_changes, &settlement.left_out),
            "mergedRef": settlement.resolved_merged_ref,
            "leftOut": settlement.left_out,
            "mergedWithChanges": settlement.merged_with_changes,
            "acceptedTip": settlement.provenance_ref,
            "acceptedRef": settlement.accepted_ref,
        }));
    }
    (!settlement.integrated).then(|| {
        serde_json::json!({
            "integration": "not_integrated",
            "acceptedTip": settlement.resolved_merged_ref,
            "acceptedRef": settlement.accepted_ref,
        })
    })
}

/// Distinguish hand-merged content from omitted content in partial settlement replies.
pub fn partial_integration_description(
    sha: &str,
    changed: &[String],
    left_out: &[String],
) -> String {
    let mut text = format!("partially integrated at {}", &sha[..sha.len().min(8)]);
    if !changed.is_empty() {
        text.push_str(&format!("; merged with changes: {}", changed.join(", ")));
    }
    if !left_out.is_empty() {
        text.push_str(&format!("; left out: {}", left_out.join(", ")));
    }
    text
}
