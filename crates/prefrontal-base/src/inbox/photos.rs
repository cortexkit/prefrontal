use prefrontal_core_store::inbox::InboxItem;
use serde_json::Value;

pub(super) const HOST_ATTACHMENTS_UNAVAILABLE: &str = "host_attachments_unavailable";

pub(super) fn parts(item: &InboxItem) -> &[Value] {
    if matches!(item.family.as_str(), "user_answer" | "user_clarification") {
        item.source["file_parts"]
            .as_array()
            .map(Vec::as_slice)
            .unwrap_or_default()
    } else {
        &[]
    }
}

pub(super) fn lines(item: &InboxItem) -> Vec<String> {
    let total = parts(item).len();
    let kind = if item.family == "user_answer" {
        "answer"
    } else {
        "clarification"
    };
    let id = item.source["key"].as_str().unwrap_or_default();
    (1..=total)
        .map(|n| format!("Photo {n} of {total}, attached to the user's {kind} on {id}."))
        .collect()
}

pub(super) fn without_photos(prompt: &str, lines: &[String], reason: &str) -> String {
    let total = lines.len();
    lines
        .iter()
        .enumerate()
        .fold(prompt.to_owned(), |prompt, (index, line)| {
            // Replace the appended annotation, not a matching quotation in the user's text.
            if let Some((before, after)) = prompt.rsplit_once(line) {
                let note = if reason == HOST_ATTACHMENTS_UNAVAILABLE {
                    format!(
                        "Photo {} of {total} wasn't delivered: this agent's host can't receive files yet.",
                        index + 1
                    )
                } else {
                    format!(
                        "Photo {} of {total} couldn't be shown to this model: {reason}.",
                        index + 1
                    )
                };
                format!("{before}{note}{after}")
            } else {
                prompt
            }
        })
}
