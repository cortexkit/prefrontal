use std::sync::Arc;

use prefrontal_core::ask::store::AskStoreError;
use serde_json::Value;

use super::{blocking, op_failure, CoreState, ReadFailure};

#[cfg(test)]
pub(super) static FAIL_NEXT_TERMINAL_READ: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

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
) -> Result<Vec<Value>, ReadFailure> {
    if request_ids.is_empty() {
        return Ok(Vec::new());
    }
    let store = Arc::clone(&state.store);
    blocking(move || {
        store.with_snapshot(|snapshot| {
            #[cfg(test)]
            if FAIL_NEXT_TERMINAL_READ.swap(false, std::sync::atomic::Ordering::SeqCst) {
                return Err(AskStoreError("injected terminal read failure".into()));
            }
            let asks = request_ids
                .iter()
                .map(|id| snapshot.ask(id))
                .collect::<Result<Vec<_>, _>>()?
                .into_iter()
                .flatten()
                .filter(|ask| {
                    ask.answered_at.is_some()
                        || ask.canceled_at.is_some()
                        || ask.auto_proceeded_at.is_some()
                })
                .collect::<Vec<_>>();
            let mut rows = snapshot
                .ask_wire_projections_with_hire_titles(&asks, include_hire_change_titles)?;
            rows.iter_mut().for_each(pending_ask_row);
            Ok::<_, AskStoreError>(rows)
        })
    })
    .await
    .ok_or_else(ReadFailure::worker_failed)?
    .map_err(|error| op_failure(crate::dispatch::store_err(error.to_string())))?
    .map_err(|error| op_failure(crate::dispatch::store_err(error.to_string())))
}
