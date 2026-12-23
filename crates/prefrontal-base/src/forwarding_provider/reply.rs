use serde_json::{json, Map, Value};

/// Preserve provider attachments without applying the text reader's string cap.
/// Only a consumer that negotiated the format may receive a v1 envelope.
pub fn response_value(value: Value, tool_result_v1: bool) -> Value {
    let Some(parts) = value.get("content").and_then(Value::as_array) else {
        if !tool_result_v1 {
            return value;
        }
        let mut structured = value;
        let mut images = Vec::new();
        if let Some(image) = structured.get_mut("image").and_then(Value::as_object_mut) {
            if let Some(data) = image.remove("data_b64") {
                let mut part = json!({"type":"image","data":data,"mimeType":image["mime"]});
                for (legacy, v1) in [
                    ("image_id", "id"),
                    ("width_px", "width"),
                    ("height_px", "height"),
                ] {
                    if let Some(field) = image.get(legacy) {
                        part[v1] = field.clone();
                    }
                }
                images.push(part);
            }
        }
        let mut parts = vec![json!({"type":"text","text":structured.to_string()})];
        parts.extend(images);
        return json!({"content":parts,"isError":false,"structuredContent":structured});
    };
    if tool_result_v1 {
        return value;
    }

    let mut legacy = match value.get("structuredContent") {
        Some(Value::Object(body)) => body.clone(),
        Some(body) => Map::from_iter([("result".into(), body.clone())]),
        None => Map::new(),
    };
    let mut images = Vec::new();
    let mut text = Vec::new();
    let mut attachments = Vec::new();
    for part in parts {
        match part["type"].as_str() {
            Some("text") => {
                if let Some(part) = part["text"].as_str() {
                    text.push(part);
                }
            }
            Some("image") => {
                let mut image = legacy
                    .get("image")
                    .and_then(Value::as_object)
                    .cloned()
                    .unwrap_or_default();
                image.insert("mime".into(), part["mimeType"].clone());
                image.insert("data_b64".into(), part["data"].clone());
                for (v1, legacy) in [
                    ("id", "image_id"),
                    ("width", "width_px"),
                    ("height", "height_px"),
                ] {
                    if let Some(field) = part.get(v1) {
                        image.insert(legacy.into(), field.clone());
                    }
                }
                images.push(Value::Object(image));
            }
            _ => attachments.push(part.clone()),
        }
    }
    if !text.is_empty() {
        legacy
            .entry("text")
            .or_insert_with(|| json!(text.join("\n")));
    }
    if images.len() == 1 {
        legacy.insert("image".into(), images.pop().unwrap());
    } else if !images.is_empty() {
        legacy.insert("images".into(), json!(images));
    }
    if !attachments.is_empty() {
        legacy.insert("attachments".into(), json!(attachments));
    }
    for key in ["isError", "errorCode", "held"] {
        if let Some(field) = value.get(key) {
            legacy.insert(key.into(), field.clone());
        }
    }
    Value::Object(legacy)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn screenshot() -> Value {
        json!({
            "content": [
                {"type":"text","text":"screenshot"},
                {"type":"image","mimeType":"image/png","data":"YWJj".repeat(100_000)}
            ],
            "isError":false,
            "structuredContent": {
                "outcome":"completed",
                "image":{"image_id":"img-1","width_px":1454,"height_px":840}
            }
        })
    }

    #[test]
    fn a_negotiated_screenshot_keeps_every_image_byte() {
        let reply = screenshot();
        assert_eq!(response_value(reply.clone(), true), reply);
    }

    #[test]
    fn a_legacy_screenshot_keeps_metadata_and_unclipped_attachment_data() {
        let reply = screenshot();
        let legacy = response_value(reply.clone(), false);
        assert!(legacy.get("content").is_none());
        assert!(legacy.get("structuredContent").is_none());
        assert_eq!(legacy["outcome"], "completed");
        assert_eq!(legacy["image"]["image_id"], "img-1");
        assert_eq!(legacy["image"]["width_px"], 1454);
        assert_eq!(legacy["image"]["height_px"], 840);
        assert_eq!(legacy["image"]["mime"], "image/png");
        assert_eq!(legacy["image"]["data_b64"], reply["content"][1]["data"]);
        assert_eq!(legacy["image"]["data_b64"].as_str().unwrap().len(), 400_000);
    }

    #[test]
    fn legacy_provider_bodies_are_wrapped_only_for_negotiated_consumers() {
        let legacy = json!({"outcome":"completed","state_text":"state"});
        assert_eq!(response_value(legacy.clone(), false), legacy);
        let result = response_value(legacy.clone(), true);
        assert_eq!(result["structuredContent"], legacy);
        assert_eq!(result["content"][0]["text"], legacy.to_string());
        assert_eq!(result["isError"], false);
    }

    #[test]
    fn a_legacy_provider_image_becomes_an_image_part_not_a_base64_text_blob() {
        let legacy = json!({"outcome":"completed","image":{"image_id":"img-2","mime":"image/png","width_px":1454,"height_px":840,"data_b64":"YWJj".repeat(100_000)}});
        assert_eq!(response_value(legacy.clone(), false), legacy);
        let result = response_value(legacy.clone(), true);
        assert_eq!(
            result["content"][1],
            json!({"type":"image","id":"img-2","mimeType":"image/png","width":1454,"height":840,"data":legacy["image"]["data_b64"]})
        );
        assert!(result["structuredContent"]["image"]
            .get("data_b64")
            .is_none());
        assert!(result["content"][0]["text"].as_str().unwrap().len() < 1000);
        assert_eq!(response_value(result, false)["image"], legacy["image"]);
    }

    #[test]
    fn held_replies_retain_their_marker_and_pending_details() {
        let held = json!({
            "content":[{"type":"text","text":"pending"}],
            "isError":false,
            "held":{"reason":"consent"},
            "structuredContent":{"outcome":"consent_pending","ask_id":"ask-1"}
        });
        assert_eq!(response_value(held.clone(), true), held);
        let legacy = response_value(held, false);
        assert!(legacy.get("content").is_none());
        assert_eq!(legacy["outcome"], "consent_pending");
        assert_eq!(legacy["ask_id"], "ask-1");
    }
}
