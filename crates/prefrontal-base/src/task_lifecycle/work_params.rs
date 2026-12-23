use crate::op_error::ManagerOpError;
use serde_json::Value;

/// Read a required string param from one of several accepted wire spellings.
pub fn string_param(params: &Value, fields: &[&str]) -> Result<String, ManagerOpError> {
    for field in fields {
        if let Some(value) = params
            .get(*field)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
        {
            return Ok(value.to_string());
        }
    }
    Err(ManagerOpError::invalid(format!(
        "missing string param '{}'",
        fields.first().copied().unwrap_or("value")
    )))
}

/// Read a required string param, or an `invalid_request` error naming the field.
pub fn req_str(params: &Value, field: &str) -> Result<String, ManagerOpError> {
    params
        .get(field)
        .and_then(Value::as_str)
        .map(str::to_string)
        .ok_or_else(|| ManagerOpError::invalid(format!("missing string param '{field}'")))
}

/// Read an optional integer fence (a CAS expectation such as a state version or
/// execution generation). Absent under every spelling is `None` and means "fence
/// on the live row". Present must be an integer or an integer string; anything
/// else is refused by name. Reading these with `Value::as_i64` alone turned a
/// string fence into absence, and absence into the live row's own values, so a
/// caller who fenced a settle to an older state settled the newer one.
pub fn opt_i64_fence(params: &Value, fields: &[&str]) -> Result<Option<i64>, ManagerOpError> {
    let Some((field, value)) = fields
        .iter()
        .find_map(|field| params.get(*field).map(|value| (*field, value)))
    else {
        return Ok(None);
    };
    if value.is_null() {
        return Ok(None);
    }
    if let Some(number) = value.as_i64() {
        return Ok(Some(number));
    }
    if let Some(text) = value.as_str() {
        if let Ok(number) = text.trim().parse::<i64>() {
            return Ok(Some(number));
        }
    }
    Err(ManagerOpError::invalid(format!(
        "param '{field}' must be an integer or an integer string, got {value}"
    )))
}

/// Read an optional string param (absent or non-string → None).
pub fn opt_str(params: &Value, field: &str) -> Option<String> {
    params
        .get(field)
        .and_then(Value::as_str)
        .map(str::to_string)
}
