//! The request and the refusals of `session.describe` on our wire. The types are
//! those of the shared contract crate.

use cortexkit_session_description::Scope;
pub use cortexkit_session_description::{
    ops::SESSION_DESCRIBE as OP, DescribeRequest, Refusal, SessionDescription, PROVIDES,
};
use serde_json::Value;

/// Read a request and name the member that is wrong. The request is closed: an
/// owner that ignored a member would answer another question than the one asked.
pub fn read_request(params: &Value) -> Result<DescribeRequest, Refusal> {
    let wrong = |field: &str, wanted: &str| {
        Refusal::invalid_params(field, format!("{field} must be {wanted}"))
    };
    let unknown = |field: String| {
        let message = format!(
            "session.describe takes scope (ref and epoch) and plan_id; {field} is not one of them"
        );
        Refusal::invalid_params(field, message)
    };
    let request = params
        .as_object()
        .ok_or_else(|| wrong("params", "an object"))?;
    if let Some(member) = request
        .keys()
        .find(|member| !matches!(member.as_str(), "scope" | "plan_id"))
    {
        return Err(unknown(member.clone()));
    }
    let scope = request
        .get("scope")
        .and_then(Value::as_object)
        .ok_or_else(|| wrong("scope", "an object"))?;
    if let Some(member) = scope
        .keys()
        .find(|member| !matches!(member.as_str(), "ref" | "epoch"))
    {
        return Err(unknown(format!("scope.{member}")));
    }
    let scope_ref = scope
        .get("ref")
        .and_then(Value::as_str)
        .ok_or_else(|| wrong("scope.ref", "a string"))?;
    let epoch = scope
        .get("epoch")
        .and_then(Value::as_u64)
        .ok_or_else(|| wrong("scope.epoch", "an unsigned integer"))?;
    let read = DescribeRequest::new(Scope::new(scope_ref, epoch));
    match request.get("plan_id") {
        None | Some(Value::Null) => Ok(read),
        Some(Value::String(plan_id)) => Ok(read.with_plan_id(plan_id)),
        Some(_) => Err(wrong("plan_id", "a string")),
    }
}

pub fn error_body(refusal: Refusal) -> subc_protocol::ErrorBody {
    let body = subc_protocol::ErrorBody::new(refusal.code, refusal.message);
    match refusal.detail {
        Some(detail) => {
            body.with_detail(serde_json::to_value(detail).expect("a refusal detail is JSON"))
        }
        None => body,
    }
}
