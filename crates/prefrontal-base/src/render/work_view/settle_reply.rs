use serde_json::{json, Value};

const PATH_PREVIEW: usize = 10;
const LATER_EDITS: &str = "edited by later commits on the merged branch";

fn without_automatic_paths<'a>(line: &'a str, paths: &str) -> &'a str {
    if let Some((before, _)) = line.rsplit_once("Recorded as merged with changes: ") {
        return &line[..before.len() + "Recorded as merged with changes".len()];
    }
    line.strip_suffix(&format!(": {paths}"))
        .filter(|summary| summary.ends_with(LATER_EDITS))
        .unwrap_or(line)
}

/// Keep the receipt and stored notes intact while showing path lists only once.
pub(super) fn display_value(value: &Value) -> Option<Value> {
    let mut record = value.as_object()?.clone();
    let original = value["integration"].as_str();
    let mut integration = original;
    let mut later_edit_paths = None;
    let item = value["affectedItemIds"][0].as_str();
    let mut drill_down = false;
    let mut partial = false;
    for (key, summary_prefix) in [
        ("leftOut", "; left out: "),
        ("mergedWithChanges", "; merged with changes: "),
    ] {
        let Some(paths) = value[key].as_array() else {
            continue;
        };
        let paths: Vec<_> = paths.iter().filter_map(Value::as_str).collect();
        if paths.is_empty() {
            continue;
        }
        partial = true;
        let listed = paths.join(", ");
        integration = integration.map(|summary| {
            summary
                .strip_suffix(&format!("{summary_prefix}{listed}"))
                .unwrap_or(summary)
        });
        if key == "mergedWithChanges" {
            integration = integration.map(|line| without_automatic_paths(line, &listed));
            later_edit_paths = Some(listed);
        }
        let noun = if paths.len() == 1 { "path" } else { "paths" };
        let mut preview = format!(
            "{} {noun}: {}",
            paths.len(),
            paths[..paths.len().min(PATH_PREVIEW)].join(", ")
        );
        if paths.len() > PATH_PREVIEW {
            preview.push_str(&format!("\n… and {} more", paths.len() - PATH_PREVIEW));
            drill_down = true;
        }
        record.insert(key.to_string(), json!(preview));
    }
    let integration = integration.map(str::to_owned);
    if let Some(notes) = value["notes"].as_str() {
        let rendered = notes
            .lines()
            .filter_map(|line| {
                let Some(note) = line.strip_prefix("Integration: ") else {
                    return Some(line);
                };
                if Some(note) == original {
                    return None;
                }
                // A replay can have the saved later-edit note but no integration field.
                Some(
                    later_edit_paths
                        .as_deref()
                        .map_or(line, |paths| without_automatic_paths(line, paths)),
                )
            })
            .collect::<Vec<_>>()
            .join("\n");
        record.insert(
            "notes".into(),
            json!((!rendered.is_empty()).then_some(rendered)),
        );
    }
    if let Some(summary) = integration.or_else(|| {
        (partial && value["integrated"].as_bool() != Some(false)).then_some(())?;
        let merged = value["resolvedMergedRef"].as_str()?;
        Some(format!(
            "partially integrated at {}",
            super::short_sha(merged)
        ))
    }) {
        record.insert("integration".into(), json!(summary));
    }
    if let Some(item) = item.filter(|_| drill_down) {
        record.insert(
            "paths".into(),
            json!(format!(
                "work show id={item} delivery=\"files\" lists every path"
            )),
        );
    }
    Some(Value::Object(record))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn settle_renders_partial_paths_once_on_the_first_reply_and_replay() {
        let omitted: Vec<_> = (0..12).map(|i| format!("omitted-{i:02}.txt")).collect();
        let summary = format!(
            "partially integrated at 01234567; merged with changes: edited.txt; left out: {}",
            omitted.join(", ")
        );
        let mut receipt = json!({
            "affectedItemIds": ["wi_partial"],
            "resolvedMergedRef": "0123456789abcdef",
            "mergedWithChanges": ["edited.txt"],
            "leftOut": omitted,
            "integration": summary,
            "notes": "reviewed partial delivery",
        });
        for replay in [false, true] {
            if replay {
                receipt.as_object_mut().unwrap().remove("integration");
            }
            let rendered = super::super::dispatch(
                "work.render_value",
                &json!({"value":receipt,"label":"settled"}),
            )
            .unwrap();
            let text = rendered["rendered_text"].as_str().unwrap();
            assert!(
                text.contains("integration: partially integrated at 01234567"),
                "{text}"
            );
            assert!(
                text.contains("leftOut: 12 paths") && text.contains("2 more"),
                "{text}"
            );
            assert!(
                text.contains("work show id=wi_partial delivery=\"files\""),
                "{text}"
            );
            assert!(text.contains("reviewed partial delivery"), "{text}");
            assert_eq!(text.matches("edited.txt").count(), 1, "{text}");
            for (i, path) in omitted.iter().enumerate() {
                assert_eq!(text.matches(path).count(), usize::from(i < 10), "{text}");
            }
        }
    }
}
