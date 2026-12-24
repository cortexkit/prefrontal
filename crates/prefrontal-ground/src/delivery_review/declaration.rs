//! Reads the result declaration out of a worker's final message.

use super::{MASON_RESULT_CLOSE, MASON_RESULT_OPEN};
use serde_json::Value;

/// JSON strings may themselves contain result tags (for example a patch to this parser).
/// Locate framing after the complete JSON value, never inside a quoted patch or log.
pub fn json_close_offset(text: &str) -> Option<usize> {
    let mut stream = serde_json::Deserializer::from_str(text).into_iter::<Value>();
    stream.next()?.ok()?;
    let end = stream.byte_offset();
    let whitespace = text[end..].len() - text[end..].trim_start().len();
    text[end + whitespace..]
        .starts_with(MASON_RESULT_CLOSE)
        .then_some(end + whitespace)
}

pub fn declaration_value(text: &str) -> Option<Value> {
    let mut remaining = text;
    let mut latest = None;
    while let Some(open) = remaining.find(MASON_RESULT_OPEN) {
        let start = open + MASON_RESULT_OPEN.len();
        if let Some(close) = json_close_offset(&remaining[start..]) {
            latest = serde_json::from_str(&remaining[start..start + close]).ok();
            remaining = &remaining[start + close + MASON_RESULT_CLOSE.len()..];
        } else {
            remaining = &remaining[start..];
        }
    }
    latest
}

pub fn work_surface_delivery_value(text: Option<&str>) -> Value {
    let Some(text) = text else { return Value::Null };
    declaration_value(text).unwrap_or(Value::Null)
}

/// True when a merged ref is written as a commit id (7 to 40 hex digits) rather
/// than a ref name, so it names the same object in every clone of the repository.
pub fn is_commit_id_like(reference: &str) -> bool {
    (7..=40).contains(&reference.len()) && reference.bytes().all(|byte| byte.is_ascii_hexdigit())
}
