//! The settlement header that leads `work show` for a settled work item.
//!
//! Self-contained (serde_json and chrono only) because the work-view renderer that uses it is
//! also compiled into the render integration tests by file path, outside this crate.

use serde_json::Value;

fn short_ref(sha: &str) -> &str {
    sha.get(..sha.len().min(12)).unwrap_or(sha)
}

fn one_line(value: &str) -> String {
    value.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn path_list(value: &Value) -> String {
    let paths = value
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect::<Vec<_>>();
    if paths.is_empty() {
        "none".to_string()
    } else {
        paths.join(", ")
    }
}

/// Render a settled item's head from the settlement view the show path builds: the settlement
/// first, then any failure on the settled execution as history. It never says that no
/// successful delivery is available, because the settlement is the record that one was
/// accepted.
pub fn render_settled_delivery(item_id: &str, view: &Value) -> String {
    let merged_ref = view["mergedRef"].as_str().unwrap_or("unknown");
    let delivered = view["settledDelivery"].as_str().unwrap_or("unknown");
    let policy = view["policy"].as_str().unwrap_or("unknown");
    let when = view["settledAt"]
        .as_i64()
        .and_then(chrono::DateTime::from_timestamp_millis)
        .map(|at| at.format("%Y-%m-%d %H:%M:%S UTC").to_string())
        .unwrap_or_else(|| "not recorded".to_string());
    let score = view["workQuality"]
        .as_i64()
        .map(|score| score.to_string())
        .unwrap_or_else(|| "not recorded".to_string());
    let unscored = view["unscored"].as_bool() == Some(true);
    let mut lines = vec![if unscored {
        format!("SETTLED UNSCORED — {item_id}")
    } else {
        format!("SETTLED — {item_id}")
    }];
    if view["integrated"].as_bool() == Some(false) {
        lines.push(format!(
            "Settled without integration: delivery {} kept at {} (policy: {policy})",
            short_ref(delivered),
            view["acceptedRef"].as_str().unwrap_or("no accepted ref"),
        ));
    } else {
        lines.push(format!(
            "Settled at {} (policy: {policy})",
            short_ref(merged_ref)
        ));
    }
    lines.push(format!(
        "Merged with changes: {}",
        path_list(&view["mergedWithChanges"])
    ));
    lines.push(format!("Left out: {}", path_list(&view["leftOut"])));
    lines.push(if unscored {
        "Score: unscored".to_string()
    } else {
        format!("Score: {score}")
    });
    lines.push(format!("When: {when}"));
    lines.push(format!(
        "Settled delivery: {} (operation {})",
        short_ref(delivered),
        view["operationId"].as_str().unwrap_or("unknown"),
    ));
    if let Some(notes) = view["notes"]
        .as_str()
        .filter(|notes| !notes.trim().is_empty())
    {
        if unscored {
            lines.push(format!("Notes: {notes}"));
        } else {
            lines.extend(
                notes
                    .lines()
                    .filter(|line| {
                        line.starts_with("kept both: ")
                            || line.starts_with("updated: ")
                            || line.starts_with("Carry baseline: ")
                    })
                    .map(str::to_string),
            );
        }
    }
    if let Some(failure) = view
        .get("laterFailure")
        .filter(|failure| failure.is_object())
    {
        let reason = failure["error"]
            .as_str()
            .or_else(|| failure["terminalReason"].as_str())
            .map(one_line)
            .unwrap_or_else(|| "not recorded".to_string());
        let run = if failure["laterRevision"].as_bool() == Some(true) {
            "a later revision run failed"
        } else {
            "the execution's last run failed"
        };
        lines.push(String::new());
        lines.push(format!(
            "History: {run}: {reason}; the settled delivery is {}.",
            short_ref(delivered)
        ));
        // A settlement finalizes its execution, which then cannot be prompted again, so the
        // failed run always ended before the settlement was recorded.
        lines.push(format!(
            "Failed run: execution {}, state {}, reason {}. Settlement was recorded after that run ended; the item is closed.",
            failure["backgroundTaskId"].as_str().unwrap_or("unknown"),
            failure["status"].as_str().unwrap_or("error"),
            failure["terminalReason"].as_str().unwrap_or("not recorded"),
        ));
    }
    lines.join("\n")
}
