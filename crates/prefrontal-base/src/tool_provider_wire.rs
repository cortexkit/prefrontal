//! The new control contracts share the existing route's wire envelopes.
pub use cortexkit_role_tool_provider::call_yield::parse_yield_request as yield_arguments;
pub use cortexkit_role_tool_provider::stop_session::check_request as stop_arguments;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn existing_yield_envelope_uses_the_same_sdk_request_and_error_types() {
        use subc_protocol::{tool_call::ToolCallRequest, ErrorBody};

        let wire = serde_json::json!({
            "name": "tool.yield",
            "arguments": {"call_key":"call-1","reason":"person_message"},
            "call_key": "envelope-key",
            "origin": {"carrier":{"kind":"reserved","module_id":"runner"},"call_key":"origin-1"}
        });
        let mut request: ToolCallRequest = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(serde_json::to_value(&request).unwrap(), wire);

        let error: ErrorBody = yield_arguments(&request).unwrap_err();
        assert_eq!(error.code, "invalid_request");
        assert_eq!(error.detail.unwrap()["field"], "call_key");

        request.call_key = None;
        let args = yield_arguments(&request).unwrap();
        assert_eq!(args.call_key, "call-1");
        assert_eq!(args.reason, "person_message");
    }
}
