use prefrontal_core_module::request_liveness::{tool_call_label, MAX_CONTROL_REQUEST_BYTES};
use serde::Deserialize;
use serde_json::value::RawValue;
use subc_client_rs::HandlerOutcome;

use super::{error_outcome, MethodEnvelope, ToolCallEnvelope};

/// Hash the original params bytes so a retry must match even when two inputs
/// would render the same text. The surrounding management envelope isn't content.
pub(super) fn chat_params_hash(body: &[u8]) -> [u8; 32] {
    use sha2::{Digest, Sha256};
    #[derive(Deserialize)]
    struct Params<'a> {
        #[serde(borrow)]
        params: Option<&'a RawValue>,
    }
    let decoded = serde_json::from_slice::<Params<'_>>(body).ok();
    let bytes = decoded
        .and_then(|decoded| decoded.params)
        .map_or(b"null".as_slice(), |params| params.get().as_bytes());
    Sha256::digest(bytes).into()
}

const APPEND_WIRE_BYTES: usize = 64 * 1024;
const ARTIFACT_CREATE_WIRE_BYTES: usize = 8 * 1024 * 1024;
const IMPORT_HISTORY_WIRE_BYTES: usize = 32 * 1024 * 1024;
const INSTALL_VIEW_WIRE_BYTES: usize = 8 * 1024 * 1024;

fn management_budget(body: &[u8]) -> usize {
    #[derive(Deserialize)]
    struct Operation<'a> {
        #[serde(borrow)]
        method: &'a RawValue,
    }
    // Serde skips every other top-level member without building a parameter tree.
    // The borrowed token also bounds what we decode for the operation name itself.
    let method = serde_json::from_slice::<Operation<'_>>(body)
        .ok()
        .map(|op| op.method.get())
        .filter(|raw| raw.len() <= 256)
        .and_then(|raw| serde_json::from_str::<String>(raw).ok());
    match method.as_deref() {
        Some("attachment.append" | "artifact.append") => APPEND_WIRE_BYTES,
        Some("artifact.create") => ARTIFACT_CREATE_WIRE_BYTES,
        Some("runner_head.import_history") => IMPORT_HISTORY_WIRE_BYTES,
        Some("runner_head.install_view") => INSTALL_VIEW_WIRE_BYTES,
        _ => MAX_CONTROL_REQUEST_BYTES,
    }
}

fn decode_with_budget<T>(
    body: &[u8],
    tool_provider: bool,
    decode: impl FnOnce(&[u8]) -> T,
) -> Result<T, HandlerOutcome> {
    let limit = if tool_provider || body.len() > IMPORT_HISTORY_WIRE_BYTES {
        MAX_CONTROL_REQUEST_BYTES
    } else if body.len() > APPEND_WIRE_BYTES {
        management_budget(body)
    } else {
        APPEND_WIRE_BYTES
    };
    if body.len() > limit {
        return Err(error_outcome("request_body_too_large", "The request is larger than prefrontal accepts for this operation. Split it, or send large files through the chunked upload operations."));
    }
    Ok(decode(body))
}

pub(super) enum DecodedRequest {
    Management(serde_json::Result<MethodEnvelope>),
    Tool(serde_json::Result<ToolCallEnvelope>),
}

impl DecodedRequest {
    pub(super) fn decode(body: &[u8], tool_provider: bool) -> Result<Self, HandlerOutcome> {
        decode_with_budget(body, tool_provider, |body| {
            if tool_provider {
                Self::Tool(serde_json::from_slice(body))
            } else {
                Self::Management(serde_json::from_slice(body))
            }
        })
    }

    pub(super) fn method(&self) -> Option<&str> {
        match self {
            Self::Management(Ok(envelope)) => Some(&envelope.method),
            Self::Tool(Ok(call)) => Some(&call.name),
            _ => None,
        }
    }

    pub(super) fn label(&self) -> String {
        match self {
            Self::Management(Ok(envelope)) => envelope.method.clone(),
            Self::Tool(Ok(call)) => tool_call_label(&call.name, &call.arguments),
            _ => "<unlabelled request>".into(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn oversized_control_and_append_never_decode_the_parameter_tree() {
        let controls = "x".repeat(MAX_CONTROL_REQUEST_BYTES);
        let chunk = "A".repeat(APPEND_WIRE_BYTES);
        let requests = [
            (
                false,
                format!(r#"{{"method":"board.state","params":{{"x":"{controls}"}}}}"#),
            ),
            (
                true,
                format!(
                    r#"{{"name":"work","method":"artifact.create","arguments":{{"x":"{controls}"}}}}"#
                ),
            ),
            (
                false,
                format!(r#"{{"params":{{"bytes_b64":"{chunk}"}},"method":"attachment.append"}}"#),
            ),
            (
                false,
                format!(
                    r#"{{"method":"artifact\u002eappend","params":{{"bytes_b64":"{chunk}"}}}}"#
                ),
            ),
        ];
        let decodes = std::cell::Cell::new(0);
        for (tool_provider, body) in requests {
            let refused = decode_with_budget(body.as_bytes(), tool_provider, |_| {
                decodes.set(decodes.get() + 1);
            });
            assert!(
                matches!(refused, Err(HandlerOutcome::Error { code, .. }) if code == "request_body_too_large")
            );
        }
        assert_eq!(decodes.get(), 0);
    }

    #[test]
    fn inline_artifact_bulk_body_decodes_with_method_before_or_after_params() {
        use base64::Engine;
        let encoded = base64::engine::general_purpose::STANDARD.encode(vec![b'a'; 1024 * 1024]);
        let params = format!(
            r#"{{"kind":"file","title":"fixture.txt","mime":"text/plain","bytes_b64":"{encoded}"}}"#
        );
        for body in [
            format!(r#"{{"method":"artifact.create","params":{params}}}"#),
            format!(r#"{{"params":{params},"method":"artifact.create"}}"#),
        ] {
            assert!(body.len() > MAX_CONTROL_REQUEST_BYTES);
            let Ok(DecodedRequest::Management(Ok(request))) =
                DecodedRequest::decode(body.as_bytes(), false)
            else {
                panic!("valid inline artifact body fits the artifact.create budget");
            };
            assert_eq!(request.method, "artifact.create");
            assert_eq!(request.params["bytes_b64"], encoded);
        }
    }

    #[test]
    fn work_writer_request_label_includes_the_action() {
        for (tool, body, label) in [
            (
                true,
                br#"{"name":"work","arguments":{"action":"prompt"}}"#.as_slice(),
                "tool_call.work:prompt",
            ),
            (
                true,
                br#"{"name":"ask","arguments":{"action":"prompt"}}"#.as_slice(),
                "tool_call.ask",
            ),
            (
                false,
                br#"{"method":"manager.prompt","arguments":{"action":"run"}}"#.as_slice(),
                "manager.prompt",
            ),
        ] {
            let Ok(request) = DecodedRequest::decode(body, tool) else {
                panic!("request fits the budget")
            };
            assert_eq!(request.label(), label);
        }
    }
}
