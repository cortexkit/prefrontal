//! Read-only agent observations for basal, the script-based flow engine.
//! Basal enforces the flow's approved grant before asking for observations.
use crate::op_error::ManagerOpError;
use serde::Deserialize;
use serde_json::{json, Value};

pub const OP: &str = "agent.facts";
pub const GROUPS: &[&str] = &[
    "identity",
    "residence",
    "activity",
    "model",
    "attention",
    "board",
    "inbox",
    "work",
];

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    pub flow_id: String,
    pub flow_version: i64,
    pub agent: String,
    #[serde(default)]
    pub fields: Vec<String>,
    #[serde(default)]
    pub include: Vec<String>,
    pub max_age_ms: Option<i64>,
}

pub fn error(code: &'static str, message: impl Into<String>) -> ManagerOpError {
    ManagerOpError {
        code,
        message: message.into(),
    }
}
pub fn store_error(e: impl std::fmt::Display) -> ManagerOpError {
    error("facts_store_error", e.to_string())
}

pub fn validate_request(request: &Request) -> Result<(), ManagerOpError> {
    if request.flow_id.is_empty() {
        return Err(error("facts_invalid_request", "flow_id must not be empty"));
    }
    if request.agent.is_empty() {
        return Err(error("facts_invalid_request", "agent must not be empty"));
    }
    if request.flow_version < 1 {
        return Err(error(
            "facts_invalid_request",
            format!(
                "flow_version must be at least 1; got {}",
                request.flow_version
            ),
        ));
    }
    if let Some(age) = request.max_age_ms.filter(|age| *age < 0) {
        return Err(error(
            "facts_invalid_request",
            format!("max_age_ms must not be negative; got {age}"),
        ));
    }
    for field in &request.fields {
        let group = field.split('.').next().unwrap_or("");
        if !GROUPS.contains(&group) {
            return Err(error(
                "facts_invalid_request",
                format!(
                    "unknown field group {group:?} (allowed: {})",
                    GROUPS.join(", ")
                ),
            ));
        }
        if field.split('.').any(str::is_empty) {
            return Err(error(
                "facts_invalid_request",
                format!("empty selector segment in {field:?}"),
            ));
        }
    }
    if let Some(include) = request
        .include
        .iter()
        .find(|field| field.as_str() != "text")
    {
        return Err(error(
            "facts_invalid_request",
            format!("include accepts only \"text\"; got {include:?}"),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod validation_tests {
    use super::*;

    fn valid_request() -> Request {
        Request {
            flow_id: "facts-flow".to_owned(),
            flow_version: 1,
            agent: "agent".to_owned(),
            fields: Vec::new(),
            include: Vec::new(),
            max_age_ms: None,
        }
    }

    fn assert_rejection(request: Request, expected: &str) {
        let refusal = validate_request(&request).unwrap_err();
        assert_eq!(refusal.code, "facts_invalid_request");
        assert_eq!(refusal.message, expected);
    }

    #[test]
    fn facts_rejects_unknown_field_group_with_allowed_groups() {
        let mut request = valid_request();
        request.fields = vec!["foo".to_owned()];

        assert_rejection(
            request,
            "unknown field group \"foo\" (allowed: identity, residence, activity, model, attention, board, inbox, work)",
        );
    }

    #[test]
    fn facts_rejects_empty_selector_segment_with_selector() {
        let mut request = valid_request();
        request.fields = vec!["activity..x".to_owned()];

        assert_rejection(request, "empty selector segment in \"activity..x\"");
    }

    #[test]
    fn facts_rejects_unsupported_include_with_value() {
        let mut request = valid_request();
        request.include = vec!["activity".to_owned()];

        assert_rejection(request, "include accepts only \"text\"; got \"activity\"");
    }

    #[test]
    fn facts_rejects_flow_version_below_one_with_value() {
        let mut request = valid_request();
        request.flow_version = 0;

        assert_rejection(request, "flow_version must be at least 1; got 0");
    }

    #[test]
    fn facts_rejects_negative_max_age_with_value() {
        let mut request = valid_request();
        request.max_age_ms = Some(-1);

        assert_rejection(request, "max_age_ms must not be negative; got -1");
    }

    #[test]
    fn facts_rejects_empty_flow_id_by_name() {
        let mut request = valid_request();
        request.flow_id.clear();

        assert_rejection(request, "flow_id must not be empty");
    }

    #[test]
    fn facts_rejects_empty_agent_by_name() {
        let mut request = valid_request();
        request.agent.clear();

        assert_rejection(request, "agent must not be empty");
    }
}

pub fn fact(
    value: Value,
    status: &str,
    observed_at: Option<i64>,
    now: i64,
    kind: &str,
    reference: &str,
    durable: bool,
    privacy: &str,
) -> Value {
    json!({"value": value, "status": status, "as_of": now, "observed_at": observed_at,
        "source": {"kind": kind, "ref": reference, "survives_restart": durable}, "privacy": privacy})
}
pub fn stored(value: Value, at: i64, now: i64, reference: &str, privacy: &str) -> Value {
    fact(
        value,
        "ok",
        Some(at),
        now,
        "store",
        reference,
        true,
        privacy,
    )
}
pub fn unknown(now: i64, reference: &str, privacy: &str) -> Value {
    fact(
        Value::Null,
        "unknown",
        None,
        now,
        "memory",
        reference,
        false,
        privacy,
    )
}

/// Dotted selectors select whole Fact envelopes, never pieces of their metadata.
pub fn select_group(
    group: &str,
    value: Value,
    selectors: &[String],
) -> Result<Value, ManagerOpError> {
    if selectors.is_empty()
        || selectors.iter().any(|selector| selector == group)
        || value.get("status").is_some()
    {
        return Ok(value);
    }
    let mut selected = json!({});
    for selector in selectors
        .iter()
        .filter(|selector| selector.starts_with(&format!("{group}.")))
    {
        let path: Vec<_> = selector.split('.').skip(1).collect();
        let mut source = &value;
        for key in &path {
            if source.get("status").is_some() {
                return Err(error(
                    "facts_invalid_request",
                    "selectors cannot traverse a Fact envelope",
                ));
            }
            source = source.get(*key).ok_or_else(|| {
                error("facts_invalid_request", format!("unknown field {selector}"))
            })?;
        }
        let mut target = &mut selected;
        for key in path.iter().take(path.len() - 1) {
            if target.get(*key).is_none() {
                target[*key] = json!({});
            }
            target = &mut target[*key];
        }
        target[*path.last().expect("dotted selector has field")] = source.clone();
    }
    Ok(selected)
}

pub fn unknown_store(now: i64, reference: &str, privacy: &str) -> Value {
    fact(
        Value::Null,
        "unknown",
        None,
        now,
        "store",
        reference,
        true,
        privacy,
    )
}
