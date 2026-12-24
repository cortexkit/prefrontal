use serde_json::Value;

/// String budget for one delivery reply field. The renderer emits "in full"
/// only below [`super::DELIVERY_REVIEW_BYTE_BUDGET`], and this cap allows a
/// delivery reply exactly that much from the same constant, so the two use one
/// measure. Every other field keeps the general string limit.
fn delivery_string_limit(path: &str, string_limit: usize) -> usize {
    if path == "deliveryReview" || path == "deliveryInventory" {
        super::DELIVERY_REVIEW_BYTE_BUDGET.max(string_limit)
    } else {
        string_limit
    }
}

pub(super) fn cap_reply_value_contents(
    value: &mut Value,
    path: &str,
    string_limit: usize,
    collection_limit: usize,
    omitted: &mut serde_json::Map<String, Value>,
) {
    match value {
        Value::String(text) if text.len() > delivery_string_limit(path, string_limit) => {
            let limit = delivery_string_limit(path, string_limit);
            let original = text.len();
            let mut end = limit.saturating_sub(80).min(text.len());
            while !text.is_char_boundary(end) {
                end -= 1;
            }
            text.truncate(end);
            text.push_str("… [truncated; use a narrower work.show selection]");
            record_reply_omission(omitted, path, "omittedBytes", original - text.len());
        }
        Value::Array(values) => {
            if values.len() > collection_limit {
                let removed = values.len() - collection_limit;
                values.truncate(collection_limit);
                record_reply_omission(omitted, path, "omittedItems", removed);
            }
            for (index, child) in values.iter_mut().enumerate() {
                cap_reply_value_contents(
                    child,
                    &format!("{path}[{index}]"),
                    string_limit,
                    collection_limit,
                    omitted,
                );
            }
        }
        Value::Object(object) => {
            if object.len() > collection_limit {
                let keep = object
                    .keys()
                    .take(collection_limit)
                    .cloned()
                    .collect::<std::collections::BTreeSet<_>>();
                let removed = object.len() - keep.len();
                object.retain(|key, _| keep.contains(key));
                record_reply_omission(omitted, path, "omittedFields", removed);
            }
            for (key, child) in object.iter_mut() {
                let child_path = if path.is_empty() {
                    key.clone()
                } else {
                    format!("{path}.{key}")
                };
                cap_reply_value_contents(
                    child,
                    &child_path,
                    string_limit,
                    collection_limit,
                    omitted,
                );
            }
        }
        _ => {}
    }
}

fn record_reply_omission(
    omitted: &mut serde_json::Map<String, Value>,
    path: &str,
    kind: &str,
    count: usize,
) {
    let entry = omitted
        .entry(if path.is_empty() { "reply" } else { path }.to_string())
        .or_insert_with(|| serde_json::json!({}));
    let previous = entry.get(kind).and_then(Value::as_u64).unwrap_or(0);
    entry[kind] = serde_json::json!(previous.saturating_add(count as u64));
}
