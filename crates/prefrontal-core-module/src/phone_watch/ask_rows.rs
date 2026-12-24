use std::sync::Arc;

use serde_json::Value;

use super::{blocking, CoreState};

pub(crate) fn stamp_ask_read(rows: &mut Value, version: &Value) {
    let rows = if rows.is_object() {
        match rows.get_mut("asks") {
            Some(asks) => asks,
            None => return,
        }
    } else {
        rows
    };
    if let Some(rows) = rows.as_array_mut() {
        for row in rows {
            pending_ask_row(row);
            row["asOf"] = version.clone();
        }
    }
}

/// Reminder bookkeeping is not pending-list data: retries must not change what
/// the phone displays or wake its watch. Other ask APIs retain these fields.
pub(super) fn pending_ask_row(row: &mut Value) {
    if let Some(row) = row.as_object_mut() {
        row.remove("renudgeAttempts");
        row.remove("lastRenudgedAt");
    }
}

/// Do not send a terminal row for a deleted ask or an open ask displaced from the window.
pub(super) async fn terminal_records(
    state: &CoreState,
    request_ids: Vec<String>,
    include_hire_change_titles: bool,
) -> Vec<Value> {
    if request_ids.is_empty() {
        return Vec::new();
    }
    let store = Arc::clone(&state.store);
    blocking(move || {
        store
            .with_snapshot(|snapshot| {
                let asks = request_ids
                    .iter()
                    .filter_map(|id| snapshot.ask(id).ok().flatten())
                    .filter(|ask| {
                        ask.answered_at.is_some()
                            || ask.canceled_at.is_some()
                            || ask.auto_proceeded_at.is_some()
                    })
                    .collect::<Vec<_>>();
                let mut rows = snapshot
                    .ask_wire_projections_with_hire_titles(&asks, include_hire_change_titles)
                    .unwrap_or_default();
                rows.iter_mut().for_each(pending_ask_row);
                rows
            })
            .unwrap_or_default()
    })
    .await
    .unwrap_or_default()
}
