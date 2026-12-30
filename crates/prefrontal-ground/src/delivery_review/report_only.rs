use base64::Engine;
use serde_json::{json, Value};

use crate::internal_docs::InternalDoc;
use crate::tool_result_pages::{self, MAX_MODEL_VISIBLE_LINES};

use super::{encoded_text_bytes, internal_doc_path_selected, is_markdown_internal_doc};

pub(super) fn has_carried_docs(frozen: &str) -> bool {
    crate::internal_docs::parse(frozen).is_ok_and(|docs| docs.iter().any(|doc| !doc.uncarried))
}

fn captured_text(doc: &InternalDoc) -> Option<String> {
    if doc.uncarried || doc.skip_reason().is_some() || doc.refusal.is_some() {
        return None;
    }
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(doc.content_base64.as_deref()?)
        .ok()?;
    if bytes.len() as u64 != doc.size || bytes.contains(&0) {
        return None;
    }
    String::from_utf8(bytes).ok()
}

fn call(id: &str, path: &str, offset: usize) -> Value {
    json!({"action":"show", "id":id, "delivery":"full", "paths":[path], "offset":offset})
}

pub fn sections(frozen: &str, params: &Value, id: &str) -> (String, Vec<String>) {
    let mut navigation = String::new();
    let mut reports = Vec::new();
    let selection = params["files"].as_array().filter(|paths| !paths.is_empty());
    let docs = crate::internal_docs::parse(frozen).unwrap_or_default();
    for (doc, text) in docs
        .iter()
        .filter(|doc| {
            selection.is_none_or(|paths| {
                paths
                    .iter()
                    .filter_map(Value::as_str)
                    .any(|path| internal_doc_path_selected(path, &doc.path))
            })
        })
        .filter_map(|doc| captured_text(doc).map(|text| (doc, text)))
        .take(crate::internal_docs::DISPLAY_ROW_CAP)
    {
        let line = format!(
            "{} · {} bytes\n{}\n",
            doc.path,
            doc.size,
            call(id, &doc.path, 0)
        );
        if encoded_text_bytes(&navigation) + encoded_text_bytes(&line)
            > super::OVER_CEILING_FALLBACK_BYTES
        {
            break;
        }
        if navigation.is_empty() {
            navigation.push_str("\nRead each internal doc, as delivered, with:\n");
        }
        navigation.push_str(&line);
        if is_markdown_internal_doc(&doc.path) {
            reports.push(format!("\n--- {} (captured) ---\n{text}\n", doc.path));
        }
    }
    (navigation, reports)
}

/// One internal document named by its exact path, page by page. A call that leaves
/// `delivery` out means the text too; only `files` asks for the list.
pub fn read_page(frozen: &str, params: &Value, id: &str) -> Option<super::ReviewPage> {
    if params["delivery"] == "files" {
        return None;
    }
    let [path] = params["files"].as_array()?.as_slice() else {
        return None;
    };
    let path = path.as_str()?;
    if !crate::internal_docs::is_carried_path(path) {
        return None;
    }
    let docs = crate::internal_docs::parse(frozen).ok()?;
    let doc = docs.iter().find(|doc| doc.path == path)?;
    let text = captured_text(doc)?;
    let offset = super::selected_single::page_offset(params);
    let header = format!("--- {path} (captured; {} bytes) ---\n", doc.size);
    // Leave room for the work item and execution details. If the combined
    // reply is still too large, the tool returns the report page by itself.
    let budget = super::tool_review_budget(false);
    let render = |page: &Value| format!("{header}{}", tool_result_pages::page_text(page));
    let page = tool_result_pages::page_fitting(
        &text,
        offset,
        &[],
        Value::Null,
        |next| call(id, path, next),
        |page| {
            let rendered = render(page);
            encoded_text_bytes(&rendered) <= budget
                && tool_result_pages::text_lines(&rendered) <= MAX_MODEL_VISIBLE_LINES
        },
    );
    Some(match page {
        Ok(page) => super::ReviewPage {
            text: render(&page),
            next_offset: page["next_offset"].as_u64().map(|end| end as usize),
        },
        Err(error) => {
            format!("This internal doc couldn't be read from the delivery: {error}").into()
        }
    })
}

/// The review header's size line. A whole-file review that carries internal
/// docs but no tracked change says so instead of printing "0 files", because
/// its delivery is those docs, listed below. An empty delivery keeps the counts.
pub(crate) fn counts_line(
    carries_docs: bool,
    files: usize,
    (insertions, deletions): (u64, u64),
) -> String {
    if carries_docs && files == 0 {
        "\nNo tracked diff in this review.\n\n".to_owned()
    } else {
        format!("\n{files} files · +{insertions}/-{deletions} · ~")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn one_named_report_is_shown_unless_only_the_list_is_asked_for() {
        let path = ".cortexkit/internal-docs/investigations/report.md";
        let frozen =
            json!([{"path": path, "size": 7, "content_base64": "UmVhZCBtZQ=="}]).to_string();
        let read = |params: Value| read_page(&frozen, &params, "bg_report").map(|page| page.text);
        for params in [
            json!({"files": [path], "offset": 0}),
            json!({"files": [path], "delivery": "full"}),
        ] {
            assert!(read(params).unwrap().contains("Read me"));
        }
        assert_eq!(read(json!({"files": [path], "delivery": "files"})), None);
        assert_eq!(read(json!({"files": [path, "src/lib.rs"]})), None);
    }
}
