//! Bounded, memory-only attribution for cache disposal refusals and seed failures.

use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use serde::Serialize;
use std::collections::{BTreeMap, VecDeque};
use std::path::Path;
use std::sync::{Mutex, OnceLock};

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct Record {
    task_id: String,
    path: String,
    stage: &'static str,
    reason: &'static str,
    detail: String,
    count: u64,
}
prefrontal_core::held_bytes!(Record {
    task_id,
    path,
    detail
});

#[derive(Default)]
struct Diagnostics {
    counts: BTreeMap<&'static str, u64>,
    recent: VecDeque<Record>,
}
prefrontal_core::held_bytes!(entries(recent) Diagnostics { counts, recent });

fn state() -> &'static Mutex<Diagnostics> {
    static STATE: OnceLock<Mutex<Diagnostics>> = OnceLock::new();
    prefrontal_core::held_memory::once("worktree.cache_diagnostics", &STATE)
}

pub fn record(task: &str, path: &Path, stage: &'static str, reason: &'static str, detail: &str) {
    let mut state = state().lock().expect("cache diagnostics poisoned");
    let count = state.counts.entry(reason).or_default();
    *count = count.saturating_add(1);
    let path = path.to_string_lossy().into_owned();
    let previous = state.recent.iter().position(|entry| {
        entry.task_id == task
            && entry.path == path
            && entry.stage == stage
            && entry.reason == reason
    });
    let count = previous
        .and_then(|index| state.recent.remove(index))
        .map_or(1, |entry| entry.count.saturating_add(1));
    let entry = Record {
        task_id: task.chars().take(256).collect(),
        path: path.chars().take(4096).collect(),
        stage,
        reason,
        detail: detail.chars().take(512).collect(),
        count,
    };
    // Log a new refusal and exponentially spaced repeats, rather than every
    // maintenance tick. Health keeps cumulative reason counts and recent owners.
    if count.is_power_of_two() {
        eprintln!(
            "[{PREFRONTAL_MODULE_ID}] INFO: cache disposal record {}",
            serde_json::to_string(&entry).unwrap_or_default()
        );
    }
    state.recent.push_back(entry);
    if state.recent.len() > 64 {
        state.recent.pop_front();
    }
}

/// Whether a terminal task row's recorded checkout is already gone, so the cache
/// sweep can skip it before loading the task and restoring its archived payloads.
/// A row whose page couldn't project a path isn't screened here; the sweep falls
/// back to the full task lookup for it.
pub fn recorded_checkout_absent(task: &str, recorded_path: Option<&str>) -> bool {
    let Some(path) = recorded_path.map(prefrontal_core::stored_path::resolve_stored_path) else {
        return false;
    };
    if path.is_dir() {
        return false;
    }
    record(
        task,
        &path,
        "eligibility",
        "not_due_or_absent",
        "row owner has no live checkout or is not cache-eligible",
    );
    true
}

pub fn snapshot() -> serde_json::Value {
    let state = state().lock().expect("cache diagnostics poisoned");
    serde_json::json!({ "reasonCounts": state.counts, "recent": state.recent })
}
