use super::*;
use serde_json::json;

// Reference implementation retains the old allocation-based size checks so the
// tests compare the complete output and cut points, not just the final size.
fn original_cap(mut value: Value) -> Value {
    let original_bytes = serde_json::to_vec(&value).map_or(0, |bytes| bytes.len());
    let mut omitted = serde_json::Map::new();
    cap_reply_value_contents(
        &mut value,
        "",
        TOOL_REPLY_STRING_LIMIT,
        TOOL_REPLY_COLLECTION_LIMIT,
        &mut omitted,
    );
    let target = TOOL_REPLY_BYTE_LIMIT.saturating_sub(TOOL_REPLY_TRUNCATION_RESERVE);
    let mut current = serde_json::to_vec(&value).map_or(usize::MAX, |bytes| bytes.len());
    if current > target {
        cap_reply_value_contents(&mut value, "", 1024, 20, &mut omitted);
        current = serde_json::to_vec(&value).map_or(usize::MAX, |bytes| bytes.len());
    }
    if !omitted.is_empty() {
        if let Some(object) = value.as_object_mut() {
            object.insert("replyTruncation".into(), json!({
                "limitBytes": TOOL_REPLY_BYTE_LIMIT, "originalBytes": original_bytes, "fields": omitted,
            }));
        }
    }
    if current > TOOL_REPLY_BYTE_LIMIT.saturating_sub(1024)
        || serde_json::to_vec(&value).map_or(true, |bytes| bytes.len() > TOOL_REPLY_BYTE_LIMIT)
    {
        let mut compact = serde_json::Map::new();
        for name in ["outcome", "status", "resolvedMergedRef", "nextAction"] {
            if let Some(field) = value.get(name) {
                compact.insert(name.into(), field.clone());
            }
        }
        compact.insert("replyTruncation".into(), json!({
            "limitBytes": TOOL_REPLY_BYTE_LIMIT, "originalBytes": original_bytes, "fields": omitted,
            "detail": "reply compacted to fit the transport limit",
        }));
        value = Value::Object(compact);
    }
    value
}

#[test]
fn reply_cap_matches_original_cuts_and_counts_bytes() {
    let unchanged = json!({"outcome": "ok", "text": "é\n\"\\"});
    REPLY_SIZE_COUNTS.with(|counts| counts.set(0));
    assert_eq!(cap_tool_reply(unchanged.clone()), unchanged);
    REPLY_SIZE_COUNTS.with(|counts| assert_eq!(counts.get(), 1));

    let compact: serde_json::Map<String, Value> = (0..100)
        .map(|outer| {
            (
                format!("{outer:03}{}", "x".repeat(200)),
                json!((0..100)
                    .map(|inner| (format!("{inner:03}"), json!(vec![0; 101])))
                    .collect::<serde_json::Map<String, Value>>()),
            )
        })
        .collect();
    let fixtures = [
        json!({"notes": "é\n\"\\".repeat(5000)}),
        json!({"entries": vec!["x".repeat(14_000); 80]}),
        Value::Object(compact),
    ];
    for (index, value) in fixtures.into_iter().enumerate() {
        let original_bytes = serde_json::to_vec(&value).unwrap().len();
        let expected = original_cap(value.clone());
        let actual = cap_tool_reply(value);
        assert_eq!(actual, expected, "fixture {index}");
        assert_eq!(actual["replyTruncation"]["originalBytes"], original_bytes);
        if index == 2 {
            assert!(actual["replyTruncation"].get("detail").is_some());
        }
    }
}
