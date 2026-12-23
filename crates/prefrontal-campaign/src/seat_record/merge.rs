use std::collections::HashMap;

use prefrontal_core::consult::LlmAttemptRecord;
use prefrontal_core_store::{AlfonsoCoreStore, SeatRecordItem};
use serde::de::DeserializeOwned;
use serde_json::Value;

use super::SeatRecordTool;

/// Freeze a submit-mode seat before reading its items or refusing its reply.
/// Text-mode seats have no record to close.
pub(crate) fn close_for_reply(
    store: &AlfonsoCoreStore,
    attempt: &LlmAttemptRecord,
    tool: SeatRecordTool,
    now_ms: i64,
) -> Option<bool> {
    let offered = attempt
        .registry_context_json
        .as_deref()
        .and_then(|json| serde_json::from_str::<Value>(json).ok())
        .is_some_and(|context| context["seat_recording"].as_str() == Some(tool.tool_name()));
    if offered {
        store
            .close_seat_record(&attempt.attempt_id, now_ms)
            .map_err(|error| log_harvest_error(attempt, "close", error))
            .ok()?;
    }
    Some(offered)
}

pub(crate) fn closed_items(
    store: &AlfonsoCoreStore,
    attempt: &LlmAttemptRecord,
    tool: SeatRecordTool,
    now_ms: i64,
) -> Option<Vec<SeatRecordItem>> {
    if !close_for_reply(store, attempt, tool, now_ms)? {
        return Some(Vec::new());
    }
    store
        .list_seat_record_items(&attempt.attempt_id)
        .map_err(|error| log_harvest_error(attempt, "read", error))
        .ok()
}

/// Rows arrive in store sequence order, including withdrawn slots a reply can revive.
pub(crate) fn merge_for_reply<T: DeserializeOwned>(
    attempt: &LlmAttemptRecord,
    rows: &[SeatRecordItem],
    submitted: Vec<T>,
    id: impl Fn(&T) -> Option<&str>,
) -> Option<Vec<T>> {
    if rows.is_empty() {
        return Some(submitted);
    }
    let mut unmatched: HashMap<_, _> = rows
        .iter()
        .enumerate()
        .map(|(slot, row)| (row.item_id.as_str(), slot))
        .collect();
    let mut replacements: Vec<_> = (0..rows.len()).map(|_| None).collect();
    let mut appended = Vec::new();
    for item in submitted {
        if let Some(slot) = id(&item).and_then(|id| unmatched.remove(id)) {
            replacements[slot] = Some(item);
        } else {
            appended.push(item);
        }
    }
    rows.iter()
        .zip(replacements)
        .filter_map(|(row, replacement)| match replacement {
            Some(item) => Some(Ok(item)),
            None if row.withdrawn => None,
            None => Some(serde_json::from_str(&row.body_json)),
        })
        .chain(appended.into_iter().map(Ok))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| log_harvest_error(attempt, "decode", error))
        .ok()
}

fn log_harvest_error(attempt: &LlmAttemptRecord, action: &str, error: impl std::fmt::Display) {
    eprintln!(
        "[{}] WARN: seat harvest could not {action} record for {}: {error}",
        prefrontal_core::MODULE_ID,
        attempt.attempt_id,
    );
}
