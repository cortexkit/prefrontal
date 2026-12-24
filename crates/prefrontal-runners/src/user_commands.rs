//! Person-only command relay. The runner owns invocation state; core never
//! turns command replies into notices, transcript entries or model messages.

use serde_json::{json, Value};
use subc_protocol::ErrorBody;

pub const INVOKE: &str = cortexkit_role_llm_runner::ops::SESSION_USER_COMMAND;
pub const STATUS: &str = cortexkit_role_llm_runner::ops::SESSION_USER_COMMAND_STATUS;

pub fn handles(method: &str) -> bool {
    matches!(method, INVOKE | STATUS)
}

pub fn advertised(description: &Value) -> bool {
    description["majors"].as_array().is_some_and(|majors| {
        majors
            .iter()
            .any(|major| major["version"] == "llm-runner/v1")
    }) && description["capabilities"]
        .as_array()
        .is_some_and(|groups| {
            groups
                .iter()
                .any(|group| group == cortexkit_role_llm_runner::capabilities::USER_COMMANDS)
        })
}

#[test]
fn fork_answer_user_commands_advertisement_is_unchanged() {
    crate::llm_runner_consumer::broca_fork_answer_tests::unchanged(|description| {
        let enabled = advertised(description);
        assert!(!enabled);
        enabled
    });
}

#[test]
fn send_promote_user_commands_advertisement_is_unchanged() {
    use crate::llm_runner_consumer::send_promote_describe_tests as samples;
    for (name, [before, after]) in samples::pairs() {
        assert_eq!(advertised(&after), !name.contains("-pi."), "{name}");
        assert_eq!(advertised(&before), advertised(&after), "{name}");
    }
}

pub fn unsupported(reason: &str) -> ErrorBody {
    ErrorBody::new(
        "user_commands_unsupported",
        format!("user commands unavailable: {reason}"),
    )
    .with_detail(json!({"reason": reason}))
}

pub fn invalid(field: &str) -> ErrorBody {
    ErrorBody::new("invalid_request", format!("invalid user command {field}"))
        .with_detail(json!({"field": field}))
}

pub fn text<'a>(params: &'a Value, field: &str, max: usize) -> Result<&'a str, ErrorBody> {
    params[field]
        .as_str()
        .filter(|value| !value.is_empty() && value.len() <= max)
        .ok_or_else(|| invalid(field))
}

/// The incoming identity is supplied by the transport, not by request params.
/// Hash a tuple rather than concatenating delimiters: app IDs may contain any text.
pub fn invocation_id(caller: &str, app_id: &str) -> Result<String, ErrorBody> {
    if caller.is_empty() || caller.len() > 4096 || app_id.is_empty() || app_id.len() > 4096 {
        return Err(invalid("invocation_id"));
    }
    use sha2::{Digest, Sha256};
    let bytes = serde_json::to_vec(&(caller, app_id)).expect("string tuple serializes");
    Ok(format!("core/{:x}", Sha256::digest(bytes)))
}
