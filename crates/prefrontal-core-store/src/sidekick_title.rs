//! Sidekick labels shared by request recording and detail reads.

use serde_json::Value;

const MAX_TITLE_CHARS: usize = 80;
const SIDEKICK_REQUEST_TITLE: &str = "Sidekick request";

/// Keep a caller's label verbatim; otherwise summarize the first stored task.
/// Both task arrays and request objects are accepted because stored requests
/// can contain either the tasks themselves or their tool arguments.
pub fn sidekick_title(caller_title: Option<&str>, request: Option<&str>) -> String {
    if let Some(title) = caller_title.filter(|title| !title.trim().is_empty()) {
        return title.to_owned();
    }
    let Some(title) = first_task_title_from_json(request) else {
        return SIDEKICK_REQUEST_TITLE.into();
    };
    let title = title.split_whitespace().collect::<Vec<_>>().join(" ");
    if title.is_empty() {
        return SIDEKICK_REQUEST_TITLE.into();
    }
    if title.chars().count() <= MAX_TITLE_CHARS {
        return title;
    }
    // Leave room for the ellipsis and retain only whole words. A first word
    // longer than the entire label has no usable word boundary.
    let prefix: String = title.chars().take(MAX_TITLE_CHARS - 1).collect();
    let end = if title.chars().nth(MAX_TITLE_CHARS - 1) == Some(' ') {
        prefix.len()
    } else {
        prefix.rfind(' ').unwrap_or(0)
    };
    format!("{}…", prefix[..end].trim_end())
}

pub(crate) fn first_task_title_from_json(request: Option<&str>) -> Option<String> {
    first_task_title(&serde_json::from_str(request?).ok()?)
}

fn first_task_title(request: &Value) -> Option<String> {
    let task = if let Some(tasks) = request.as_array() {
        tasks.first()?
    } else if let Some(tasks) = request.get("tasks").and_then(Value::as_array) {
        tasks.first()?
    } else {
        request
    };
    let kinds = ["explore", "map", "review"];
    let mut present = kinds.iter().filter(|kind| task.get(**kind).is_some());
    let kind = *present.next()?;
    if present.next().is_some() {
        return None;
    }
    let text = task.get(kind)?.as_str()?;
    if text.trim().is_empty() {
        return None;
    }
    if kind != "review" {
        return Some(text.into());
    }
    let subject = match text {
        "staged" | "uncommitted" => format!("{text} changes"),
        _ => text.to_string(),
    };
    let mut title = format!("Comment review: {subject}");
    if let Some(files) = task.get("files") {
        let count = files.as_array()?.len();
        let noun = if count == 1 { "file" } else { "files" };
        title.push_str(&format!(" ({count} {noun})"));
    }
    Some(title)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn sidekick_titles_use_each_task_kind_and_only_the_first_task() {
        for (task, expected) in [
            (
                json!({"explore":"  Where\n is\t retry handled?  "}),
                "Where is retry handled?",
            ),
            (json!({"map":"Retry entry points"}), "Retry entry points"),
            (
                json!({"review":"uncommitted"}),
                "Comment review: uncommitted changes",
            ),
            (
                json!({"review":"base..HEAD", "files":["src/a.rs", "src/b.rs"]}),
                "Comment review: base..HEAD (2 files)",
            ),
        ] {
            let tasks = json!([task, {"map":"Not the title"}]);
            assert_eq!(sidekick_title(None, Some(&tasks.to_string())), expected);
            assert_eq!(
                sidekick_title(None, Some(&json!({"tasks":tasks}).to_string())),
                expected
            );
            assert_eq!(sidekick_title(None, Some(&task.to_string())), expected);
        }
    }

    #[test]
    fn sidekick_titles_cut_at_a_word_boundary_in_eighty_unicode_characters() {
        let request = json!([{"map":format!("{} unfinishedword", "🦀 ".repeat(36).trim_end())}]);
        assert_eq!(
            sidekick_title(None, Some(&request.to_string())),
            format!("{}…", "🦀 ".repeat(36).trim_end())
        );
        let request = json!([{"map":format!("{} tail", "a".repeat(79))}]);
        assert_eq!(
            sidekick_title(None, Some(&request.to_string())),
            format!("{}…", "a".repeat(79))
        );
        let request = json!([{"map":"x".repeat(81)}]);
        assert_eq!(sidekick_title(None, Some(&request.to_string())), "…");
    }

    #[test]
    fn sidekick_titles_keep_explicit_labels_and_fall_back_for_unreadable_requests() {
        let title = "Retry  handling — 日本語";
        assert_eq!(
            sidekick_title(Some(title), Some(r#"[{"map":"Ignored"}]"#)),
            title
        );
        for request in [
            None,
            Some("broken"),
            Some("[]"),
            Some(r#"[{"explore":42}]"#),
            Some(r#"[{"map":" "}]"#),
        ] {
            assert_eq!(sidekick_title(None, request), SIDEKICK_REQUEST_TITLE);
        }
    }
}
