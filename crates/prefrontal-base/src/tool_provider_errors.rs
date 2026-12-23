//! Keep role-contract errors at the current SDK protocol boundary.

pub use cortexkit_role_tool_provider::errors::{
    invalid_request, unknown_tool, INVALID_REQUEST, TOOL_SCHEMA_CHANGED, TOOL_SEMANTICS_CHANGED,
    UNKNOWN_TOOL,
};

#[cfg(any(test, feature = "test-support"))]
pub fn invalid_request_field(error: &subc_protocol::ErrorBody) -> Option<&str> {
    (error.code == INVALID_REQUEST).then_some(error.detail.as_ref()?.get("field")?.as_str()?)
}
