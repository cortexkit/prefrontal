//! Facts about one work execution that `work.show_composite` reports beside its state:
//! the model it runs on, and the newest commit its worktree branch made.
//!
//! Every reader here is best effort: a fact that cannot be read is left out rather than
//! failing the show, because the show is how an operator finds out what went wrong.

use prefrontal_process::Command;

use serde_json::{json, Value};

/// The model an execution runs on, from its `model_json`, as `("<provider>/<model>",
/// variant)`. Both the camelCase and snake_case spellings of the keys are read, since
/// launchers have written both. A missing provider or model id yields no model.
pub fn model_and_variant(model_json: Option<&str>) -> (Option<String>, Option<String>) {
    let Some(value) = model_json.and_then(|raw| serde_json::from_str::<Value>(raw).ok()) else {
        return (None, None);
    };
    let field = |names: &[&str]| {
        names
            .iter()
            .find_map(|name| value.get(*name).and_then(Value::as_str))
            .map(str::trim)
            .filter(|text| !text.is_empty())
            .map(str::to_string)
    };
    let model = field(&["providerID", "provider_id"])
        .zip(field(&["modelID", "model_id"]))
        .map(|(provider, model)| format!("{provider}/{model}"));
    (model, field(&["variant"]))
}

/// Share recorded routing facts across show, scoped lists, and campaign rows.
/// Missing records stay absent so renderers cannot mistake them for defaults.
pub fn add_routing_facts(
    execution: &mut Value,
    task: &prefrontal_core::manager::task_record::ManagerTaskRecord,
) {
    let routing = task
        .routing_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok());
    add_routing_facts_from(execution, task, routing.as_ref());
}

pub(crate) fn add_routing_facts_from(
    execution: &mut Value,
    task: &prefrontal_core::manager::task_record::ManagerTaskRecord,
    routing: Option<&Value>,
) {
    let (model, variant) = model_and_variant(task.model_json.as_deref());
    if let Some(model) = model {
        execution["model"] = json!(model);
    }
    if let Some(variant) = variant {
        execution["variant"] = json!(variant);
    }
    if let Some(routing) = routing.filter(|value| value.is_object()) {
        execution["routing"] = json!({
            "requirements": routing.get("requirements"),
            "modelPin": routing.get("modelPin"),
            "decisionID": routing.get("decisionID"),
            "selectionDecisionID": routing.get("selectionDecisionID"),
        });
    }
}

/// The newest commit the worktree branch made since its base, read from the repository so
/// it is still available after the worktree directory is reclaimed: `{sha, subject, atMs}`.
/// Absent when the branch has no commit of its own yet, so a fresh worker never shows its
/// base commit as its own work. The newest file change lives in `worktreeActivity`, which
/// the stall watchdog shares.
pub fn last_commit(repo_root: &str, base_sha: &str, branch: &str) -> Option<Value> {
    if repo_root.is_empty() || base_sha.is_empty() || branch.is_empty() {
        return None;
    }
    let output = Command::git()
        .arg("-C")
        .arg(prefrontal_process::git_path_str(repo_root).as_ref())
        .args(["log", "-1", "--format=%H%x1f%s%x1f%ct"])
        .arg(format!("{base_sha}..refs/heads/{branch}"))
        .arg("--")
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let text = String::from_utf8_lossy(&output.stdout);
    let mut fields = text.trim_end_matches('\n').splitn(3, '\u{1f}');
    let sha = fields.next().filter(|sha| !sha.is_empty())?;
    let subject = fields.next().unwrap_or_default();
    let at_seconds = fields.next()?.trim().parse::<i64>().ok()?;
    Some(json!({
        "sha": sha,
        "subject": subject,
        "atMs": at_seconds.saturating_mul(1000),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn model_reads_both_key_spellings_and_an_optional_variant() {
        assert_eq!(
            model_and_variant(Some(
                r#"{"providerID":"anthropic","modelID":"claude","variant":"high"}"#
            )),
            (Some("anthropic/claude".into()), Some("high".into()))
        );
        assert_eq!(
            model_and_variant(Some(r#"{"provider_id":"openai","model_id":"gpt"}"#)),
            (Some("openai/gpt".into()), None)
        );
        assert_eq!(
            model_and_variant(Some(r#"{"modelID":"orphan"}"#)),
            (None, None)
        );
        assert_eq!(model_and_variant(None), (None, None));
        assert_eq!(model_and_variant(Some("not json")), (None, None));
    }

    #[test]
    fn last_commit_is_absent_for_a_missing_repository() {
        assert_eq!(last_commit("/definitely/not/a/repo", "abc", "main"), None);
    }
}
