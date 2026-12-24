//! Ask photo validation and stored model identity parsing.

use serde_json::{json, Value};
use std::collections::HashSet;

/// Photos on one ask answer or clarification. Kept at four, the limit the apps' published
/// ask-photo samples and pickers were built against; raising it is an app contract change.
pub const ASK_ANSWER_MAX_PHOTOS: usize = 4;

/// Parse a stored model identity (`{"providerID","modelID"}` object, or `"provider/model"`
/// string) into `(provider, model)`. Used for task/hire durable model rows.
pub fn parse_model_identity(model_json: &str) -> Option<(String, String)> {
    let trimmed = model_json.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Ok(value) = serde_json::from_str::<Value>(trimmed) {
        if let (Some(provider), Some(model)) = (
            value
                .get("providerID")
                .or_else(|| value.get("providerId"))
                .and_then(Value::as_str),
            value
                .get("modelID")
                .or_else(|| value.get("modelId"))
                .and_then(Value::as_str),
        ) {
            if !provider.is_empty() && !model.is_empty() {
                return Some((provider.to_string(), model.to_string()));
            }
        }
        if let Some(s) = value.as_str() {
            return split_provider_model(s);
        }
    }
    split_provider_model(trimmed)
}

fn split_provider_model(spec: &str) -> Option<(String, String)> {
    let (provider, model) = spec.split_once('/')?;
    let provider = provider.trim();
    // Strip an optional variant segment (provider/model/variant → provider/model).
    let model = model.split('/').next().unwrap_or(model).trim();
    if provider.is_empty() || model.is_empty() {
        return None;
    }
    Some((provider.to_string(), model.to_string()))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnqueueFilePartError {
    pub code: &'static str,
    pub message: String,
}

impl EnqueueFilePartError {
    fn invalid(message: impl Into<String>) -> Self {
        Self {
            code: "invalid_request",
            message: message.into(),
        }
    }
}

/// Ask replies accept distinct, committed photo uploads. MIME comes from the upload.
pub fn validate_ask_attachments(
    attachments: Option<&Value>,
    mut lookup: impl FnMut(
        &str,
    ) -> Result<Option<prefrontal_core_store::AttachmentUploadRecord>, String>,
) -> Result<Vec<Value>, EnqueueFilePartError> {
    let Some(value) = attachments.filter(|value| !value.is_null()) else {
        return Ok(Vec::new());
    };
    let array = value
        .as_array()
        .ok_or_else(|| EnqueueFilePartError::invalid("attachments must be a list."))?;
    if array.len() > ASK_ANSWER_MAX_PHOTOS {
        return Err(EnqueueFilePartError::invalid(
            "At most four photos can be attached.",
        ));
    }
    let mut seen = HashSet::new();
    let mut parts = Vec::with_capacity(array.len());
    for attachment in array {
        if attachment.as_object().is_none_or(|fields| {
            fields
                .keys()
                .any(|key| !matches!(key.as_str(), "attachment_id" | "filename"))
        }) {
            return Err(EnqueueFilePartError::invalid(
                "Each attachment takes only attachment_id and filename.",
            ));
        }
        let id = attachment
            .get("attachment_id")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                EnqueueFilePartError::invalid("Each attachment needs an attachment_id.")
            })?;
        if !seen.insert(id) {
            return Err(EnqueueFilePartError::invalid(format!(
                "Attachment {id} is listed twice. List each photo once."
            )));
        }
        let upload = lookup(id).map_err(|message| EnqueueFilePartError {
            code: "store_error",
            message,
        })?;
        // Defer the unknown-upload refusal until after filename validation.
        if upload.as_ref().is_some_and(|upload| {
            !matches!(
                upload.mime.as_str(),
                "image/png" | "image/jpeg" | "image/webp" | "image/gif"
            )
        }) {
            return Err(EnqueueFilePartError {
                code: "attachment_not_image",
                message: "Only photos (PNG, JPEG, GIF or WebP) can be attached to a question."
                    .into(),
            });
        }
        parts.push((id, upload, attachment.get("filename")));
    }
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or(0);
    parts
        .into_iter()
        .enumerate()
        .map(|(index, (attachment_id, upload, filename))| {
            let filename = filename.and_then(Value::as_str).ok_or_else(|| {
                EnqueueFilePartError::invalid(format!("parts[{index}].filename is required"))
            })?;
            if filename.trim().is_empty() {
                return Err(EnqueueFilePartError::invalid(format!(
                    "parts[{index}].filename must not be empty"
                )));
            }
            let Some(upload) = upload else {
                return Err(EnqueueFilePartError {
                    code: "attachment_unknown",
                    message: format!("unknown attachment id {attachment_id}"),
                });
            };
            if upload.state == "expired" || (upload.state == "staging" && upload.expires_at <= now)
            {
                return Err(EnqueueFilePartError {
                    code: "attachment_expired",
                    message: format!("attachment {attachment_id} has expired"),
                });
            }
            if upload.state != "committed" {
                return Err(EnqueueFilePartError {
                    code: "attachment_incomplete",
                    message: format!("attachment {attachment_id} is not committed"),
                });
            }
            Ok(json!({"type":"file", "mime":upload.mime, "attachment_id":attachment_id, "filename":filename}))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn upload(state: &str) -> prefrontal_core_store::AttachmentUploadRecord {
        prefrontal_core_store::AttachmentUploadRecord {
            attachment_id: "att_deadbeef".into(),
            sha256: "a".repeat(64),
            size: 10,
            mime: "image/png".into(),
            chunk_bytes: 47_613,
            landed_offsets: vec![0],
            state: state.into(),
            created_at: 1,
            expires_at: i64::MAX,
            committed_at: (state == "committed").then_some(2),
        }
    }

    #[test]
    fn ask_attachment_id_requires_a_committed_upload() {
        let by_id = json!([{"filename":"a.png", "attachment_id":"att_deadbeef"}]);
        let incomplete =
            validate_ask_attachments(Some(&by_id), |_| Ok(Some(upload("staging")))).unwrap_err();
        assert_eq!(incomplete.code, "attachment_incomplete");

        let accepted =
            validate_ask_attachments(Some(&by_id), |_| Ok(Some(upload("committed")))).unwrap();
        assert_eq!(
            accepted,
            [
                json!({"type":"file", "mime":"image/png", "filename":"a.png", "attachment_id":"att_deadbeef"})
            ]
        );
    }

    #[test]
    fn ask_attachment_rejects_repeated_id_even_with_different_filenames() {
        let by_id = json!([
            {"filename":"a.png", "attachment_id":"att_deadbeef"},
            {"filename":"b.png", "attachment_id":"att_deadbeef"}
        ]);
        let refusal =
            validate_ask_attachments(Some(&by_id), |_| Ok(Some(upload("committed")))).unwrap_err();
        assert_eq!(refusal.code, "invalid_request");
    }

    #[test]
    fn ask_attachment_accepts_only_stored_photo_mime_types() {
        let by_id = json!([{"filename":"a.png", "attachment_id":"att_deadbeef"}]);
        let with_mime = |mime: &str| {
            validate_ask_attachments(Some(&by_id), |_| {
                let mut upload = upload("committed");
                upload.mime = mime.into();
                Ok(Some(upload))
            })
        };
        assert_eq!(
            with_mime("application/pdf").unwrap_err().code,
            "attachment_not_image"
        );
        for mime in ["image/png", "image/jpeg", "image/webp", "image/gif"] {
            assert_eq!(with_mime(mime).unwrap()[0]["mime"], mime);
        }
    }
}
