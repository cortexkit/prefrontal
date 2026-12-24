//! Module-owned composition for host prompt effects.
//!
//! Effect producers keep the legacy `parts` array byte-for-byte so an older
//! bundle can continue applying its delivery formatter. The module adds a
//! parallel `composed_text` array for a current bundle to forward without
//! owning wording or completion-hint policy.

pub use crate::completion_notice::{
    branch_commits_notice_line, compose_effect_payload, current_run_delivery,
    failure_notice_worktree_line, refresh_terminal_failure_payload, worker_completion_header,
};
use crate::completion_notice::{format_work_item_title, DECLARED_END_MARKER};
pub use crate::delivery_review::declaration::work_surface_delivery_value;
use prefrontal_core::manager::task_record::TaskResultRecord;
use serde_json::{json, Value};

pub(crate) use crate::delivery_review::path_history;

fn work_surface_mutation_evidence(value: &Value) -> Option<Value> {
    let entries = value.get("mutation_evidence")?.as_array()?;
    Some(Value::Array(entries.iter().map(|entry| {
        if !entry.is_object() {
            return entry.clone();
        }
        let text = |key| entry.get(key).and_then(Value::as_str).unwrap_or_default().trim();
        let mut header = json!({
            "control": text("control"),
            "expectedRed": text("expected_red"),
            "capturedOutput": text("captured_output"),
            "appliedEvidence": text("applied_evidence"),
            "outcome": entry.get("outcome").and_then(Value::as_str).filter(|v| matches!(*v, "reddened" | "undefended" | "not_reached" | "hung")).unwrap_or_default(),
        });
        for (declared, served) in [("proof_id", "proofId"), ("obligation_id", "obligationId"), ("obligation_bindings", "obligationBindings")] {
            if let Some(value) = entry.get(declared) {
                header[served] = value.clone();
            }
        }
        header
    }).collect()))
}

fn work_surface_least_confident(value: &Value) -> Option<Value> {
    let entries = value.get("least_confident").and_then(Value::as_array)?;
    Some(Value::Array(
            entries
                .iter()
                .filter_map(Value::as_object)
                .map(|entry| {
                    json!({
                        "path": entry.get("path").and_then(Value::as_str).unwrap_or_default().trim(),
                        "hunkOrSymbol": entry.get("hunk_or_symbol").and_then(Value::as_str).unwrap_or_default().trim(),
                        "why": entry.get("why").and_then(Value::as_str).unwrap_or_default().trim(),
                    })
                })
                .collect(),
        ))
}

pub fn work_surface_delivery_header(text: Option<&str>) -> Value {
    let value = work_surface_delivery_value(text);
    if value.is_null() {
        return Value::Null;
    }
    let changed = value
        .get("changed_files")
        .and_then(Value::as_array)
        .map_or(0, Vec::len);
    let mut header = json!({
        "schema_version": 1,
        "sha": value.get("commit_sha").cloned().unwrap_or(Value::Null),
        "branch": value.pointer("/artifacts/branch").cloned().unwrap_or(Value::Null),
        "repoPath": value.pointer("/artifacts/repo_path").cloned().unwrap_or(Value::Null),
        "worktreePath": value.pointer("/artifacts/worktree_path").cloned().unwrap_or(Value::Null),
        "baseSha": value.pointer("/artifacts/base_sha").cloned().unwrap_or(Value::Null),
        "executionBinding": value.pointer("/artifacts/executionBinding").cloned().unwrap_or(Value::Null),
        "deliveryObserved": value.get("delivery_observed").cloned().unwrap_or(Value::Null),
        "deliverySource": value.get("delivery_source").cloned().unwrap_or_else(|| json!("worker_declared")),
        "declarationSource": value.get("declaration_source").cloned().unwrap_or_else(|| json!("text")),
        "completionArm": value.get("completion_arm").cloned().unwrap_or(Value::Null),
        "changedFileCount": changed,
        "verified": value.get("verified").cloned().unwrap_or_else(|| json!([])),
        "acceptanceSummary": value.get("notes").cloned().unwrap_or(Value::Null),
        "status": value.get("status").cloned().unwrap_or(Value::Null),
    });
    if let Some(evidence) = work_surface_mutation_evidence(&value) {
        header["mutationEvidence"] = evidence;
    }
    if let Some(confidence) = value
        .get("confidence")
        .and_then(Value::as_u64)
        .filter(|confidence| *confidence <= 100)
    {
        header["confidence"] = json!(confidence);
    }
    if let Some(least_confident) = work_surface_least_confident(&value) {
        header["leastConfident"] = least_confident;
    }
    if let Some(stray) = value
        .get("stray_dirty_paths")
        .or_else(|| value.get("strayDirtyPaths"))
        .and_then(Value::as_array)
    {
        let paths: Vec<Value> = stray
            .iter()
            .filter_map(Value::as_str)
            .map(|path| json!(path.trim()))
            .filter(|path| path.as_str().is_some_and(|value| !value.is_empty()))
            .collect();
        if !paths.is_empty() {
            header["strayDirtyPaths"] = Value::Array(paths);
        }
    }
    header
}

pub fn work_surface_delivery_projection(results: &[TaskResultRecord]) -> Value {
    let Some(newest) = results.last() else {
        return Value::Null;
    };
    let mut delivery = work_surface_delivery_header(newest.result_text.as_deref());
    if results.len() < 2 || !delivery.is_object() {
        return delivery;
    }
    let previous = work_surface_delivery_header(results[results.len() - 2].result_text.as_deref());
    let superseded_sha = previous
        .get("sha")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|sha| !sha.is_empty())
        .unwrap_or("unknown");
    let compact_sha = superseded_sha.chars().take(8).collect::<String>();
    delivery["revisionOrdinal"] = json!(results.len());
    delivery["supersedesSha"] = json!(superseded_sha);
    // A second declaration whose head is the head it claims to supersede is
    // not a revision: nothing was committed between them. Labelling it one,
    // beside gates copied from the first, read as "reviewed again and still
    // green" for a follow-up that never reached the model.
    let newest_sha = delivery
        .get("sha")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|sha| !sha.is_empty());
    if superseded_sha != "unknown" && newest_sha == Some(superseded_sha) {
        delivery["unchangedSinceSupersededSha"] = json!(true);
        delivery["revision"] = json!(format!(
                "declaration {} of this execution carries NO new commits: head is still {compact_sha}, the previous delivery's head; treat it as the previous delivery, not a revision",
                results.len()
            ));
        return delivery;
    }
    delivery["revision"] = json!(format!(
        "revision {} of this execution (supersedes {compact_sha})",
        results.len()
    ));
    delivery
}

/// How a run ended when its worker declared `blocked` or `failed`. The task
/// itself completed, but the worker says it did not do the work.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeclaredUnfinished {
    pub status: &'static str,
    /// The declaration's notes in one bounded line; empty when it has none.
    pub reason: String,
}

/// The unfinished end that a run's recorded result declares, or `None` when it
/// declares `completed` or nothing.
pub fn declared_unfinished(result_text: Option<&str>) -> Option<DeclaredUnfinished> {
    let declaration = crate::finalization_contract::mason_declaration_value(result_text?)?;
    let status = match declaration["status"].as_str()? {
        "blocked" => "blocked",
        "failed" => "failed",
        _ => return None,
    };
    // The contract gives the reason no field of its own; it is one of the notes.
    let notes = declaration["notes"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(str::trim)
        .filter(|note| !note.is_empty())
        .collect::<Vec<_>>()
        .join(" ");
    Some(DeclaredUnfinished {
        status,
        reason: crate::task_lifecycle::work_session_items::sanitize_broca_text(&notes),
    })
}

/// The completion header of a run whose worker declared it unfinished.
pub fn declared_unfinished_header(task_id: &str, declared: &DeclaredUnfinished) -> String {
    let status = declared.status;
    if declared.reason.is_empty() {
        format!(
            "Background task {task_id} {DECLARED_END_MARKER}{status}. The worker gave no reason."
        )
    } else {
        format!(
            "Background task {task_id} {DECLARED_END_MARKER}{status}: {}",
            declared.reason
        )
    }
}

pub fn work_execution_identity_line(
    execution_id: &str,
    work_item_id: Option<&str>,
    title: Option<&str>,
) -> String {
    let Some(work_item_id) = work_item_id else {
        return format!("Execution {execution_id}");
    };
    let title = title
        .filter(|title| !title.trim().is_empty())
        .map(|title| format!(" \"{}\"", format_work_item_title(title)))
        .unwrap_or_default();
    format!("Work {work_item_id}{title} — execution {execution_id}")
}

#[cfg(test)]
mod tests {
    use super::compose_effect_payload;
    use serde_json::{json, Value};

    fn composed_notice(title: Option<&str>, status: &str) -> String {
        let mut payload = json!({
            "source_task_id": "bg_123",
            "source_work_item_id": "wi_123",
            "parts": [{
                "type": "text",
                "text": format!("Background task bg_123 {status}.")
            }]
        });
        if let Some(title) = title {
            payload["source_work_item_title"] = Value::String(title.to_string());
        }
        let composed = compose_effect_payload("notify_parent", payload);
        composed["composed_text"][0].as_str().unwrap().to_string()
    }

    #[test]
    fn execution_identity_uses_the_same_title_limits_and_keeps_unlinked_execution_visible() {
        assert_eq!(
            super::work_execution_identity_line("bg_123", Some("wi_123"), None),
            "Work wi_123 — execution bg_123"
        );
        assert_eq!(
            super::work_execution_identity_line("bg_123", None, None),
            "Execution bg_123"
        );
        assert_eq!(
            super::work_execution_identity_line("bg_123", Some("wi_123"), Some(&"界".repeat(101))),
            format!("Work wi_123 \"{}…\" — execution bg_123", "界".repeat(99))
        );
    }

    #[test]
    fn completion_notice_shows_the_stored_work_item_title() {
        assert_eq!(
            composed_notice(Some("Check delivery"), "finished (completed)"),
            "Work wi_123 \"Check delivery\" finished (completed).\nReview the delivery with work(\"show\", id=wi_123)"
        );
    }

    #[test]
    fn a_worker_that_declares_blocked_or_failed_is_announced_with_its_reason() {
        use super::{declared_unfinished, declared_unfinished_header};
        let result = |declaration: Value| {
            format!(
                "Stopped.\n<alfonso_background_result>{declaration}</alfonso_background_result>"
            )
        };
        for status in ["blocked", "failed"] {
            let text = result(serde_json::json!({
                "status": status, "changed_files": [], "commit_sha": "",
                "notes": ["The schema file is missing.\nIt was never committed.", " ", "Commit it and retry."],
            }));
            let declared = declared_unfinished(Some(&text)).unwrap();
            let header = declared_unfinished_header("bg_123", &declared);
            let status_and_reason = header.strip_prefix("Background task bg_123 ").unwrap();
            assert!(status_and_reason.starts_with(&format!("ended as {status}: ")));
            // `composed_notice` ends its header with a period.
            let notice = composed_notice(
                Some("Check delivery"),
                status_and_reason.trim_end_matches('.'),
            );
            assert_eq!(
                notice,
                format!("Work wi_123 \"Check delivery\" ended as {status}: The schema file is missing. It was never committed. Commit it and retry.\nReview the delivery with work(\"show\", id=wi_123)")
            );
        }
        let long = result(serde_json::json!({
            "status": "blocked", "changed_files": [], "notes": ["x".repeat(5_000)],
        }));
        let header =
            declared_unfinished_header("bg_123", &declared_unfinished(Some(&long)).unwrap());
        assert!(header.len() < 400, "{}", header.len());
        let silent = result(serde_json::json!({"status": "blocked", "changed_files": []}));
        assert_eq!(
            declared_unfinished_header("bg_123", &declared_unfinished(Some(&silent)).unwrap()),
            "Background task bg_123 ended as blocked. The worker gave no reason."
        );
        let done = result(serde_json::json!({"status": "completed", "changed_files": []}));
        assert_eq!(declared_unfinished(Some(&done)), None);
        assert_eq!(declared_unfinished(Some("plain text")), None);
    }

    #[test]
    fn completion_notice_names_the_refused_execution() {
        let notice = composed_notice(
            Some("Check delivery"),
            "failed (routing_launch_refused: no_route)",
        );
        assert_eq!(
            notice,
            "Work wi_123 \"Check delivery\" — execution bg_123 failed (routing_launch_refused: no_route)."
        );
        assert!(composed_notice(None, "finished (failed)")
            .starts_with("Work wi_123 — execution bg_123 finished (failed)."));
    }

    #[test]
    fn completion_notice_sanitizes_title_markup_and_newlines() {
        assert_eq!(
            composed_notice(
                Some("Check <output>\n\"now\" and `tick`"),
                "failed (stalled)"
            ),
            "Work wi_123 \"Check ‹output> 'now' and 'tick'\" — execution bg_123 failed (stalled)."
        );
    }

    #[test]
    fn completion_notice_caps_long_titles_with_an_ellipsis() {
        let title = "t".repeat(120);
        let notice = composed_notice(Some(&title), "failed (cancelled)");
        let displayed = notice
            .split_once("Work wi_123 \"")
            .unwrap()
            .1
            .split_once('"')
            .unwrap()
            .0;
        assert_eq!(displayed.chars().count(), 100);
        assert!(displayed.ends_with('…'));
        assert_eq!(
            notice,
            format!(
                "Work wi_123 \"{}…\" — execution bg_123 failed (cancelled).",
                "t".repeat(99)
            )
        );
    }

    #[test]
    fn completion_notice_omits_missing_titles() {
        assert_eq!(
            composed_notice(None, "finished (completed)"),
            "Work wi_123 finished (completed).\nReview the delivery with work(\"show\", id=wi_123)"
        );
    }
}
