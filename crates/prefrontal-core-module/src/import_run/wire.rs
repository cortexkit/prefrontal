use std::time::Duration;

use prefrontal_base::import_run::{detail_with_owner_message, OwnerOutcome};
use serde_json::{json, Value};
use subc_client_rs::{CallError, CallOptions};
use subc_protocol::{BindIdentity, ErrorBody, RouteTarget};

use crate::catalog_follower::CatalogConsumer;

use super::Clients;

const CALL_TIMEOUT: Duration = Duration::from_secs(90);

pub(super) type Result<T> = std::result::Result<T, WireError>;

#[derive(Debug)]
pub(super) enum WireError {
    Refusal { code: String, detail: Value },
    Transport,
    Running(Duration, Option<Value>),
    InvalidReply,
    MissingCheckpoint(&'static str),
}

impl WireError {
    pub(super) fn refusal(code: impl Into<String>) -> Self {
        Self::Refusal {
            code: code.into(),
            detail: Value::Null,
        }
    }

    pub(super) fn module(error: ErrorBody) -> Self {
        Self::Refusal {
            code: error.code,
            detail: detail_with_owner_message(
                error.detail.unwrap_or(Value::Null),
                Some(&error.message),
            ),
        }
    }

    pub(super) fn outcome(self) -> OwnerOutcome {
        let code = match self {
            Self::Running(delay, progress) => {
                return OwnerOutcome::Retry {
                    code: "running".into(),
                    retry_after: Some(delay),
                    progress,
                };
            }
            // The owner asks to be asked again: a program that was only just started,
            // for example, doesn't know its models yet.
            Self::Refusal { code, detail }
                if !matches!(code.as_str(), "busy" | "transient" | "fetch_unavailable") =>
            {
                return OwnerOutcome::Stop { code, detail };
            }
            Self::Refusal { code, .. } => code,
            Self::Transport => "transport".into(),
            Self::InvalidReply => "invalid_reply".into(),
            Self::MissingCheckpoint(checkpoint) => {
                tracing::error!(checkpoint, "import call is missing a durable checkpoint");
                return OwnerOutcome::Stop {
                    code: "invalid_params".into(),
                    detail: json!({ "missingCheckpoint": checkpoint }),
                };
            }
        };
        OwnerOutcome::Retry {
            code,
            retry_after: None,
            progress: None,
        }
    }
}

impl Clients {
    pub(super) async fn unbound(
        &self,
        target: RouteTarget,
        op_field: &str,
        op: &str,
        params: Value,
    ) -> Result<Value> {
        let consumer = tokio::time::timeout(
            CALL_TIMEOUT,
            CatalogConsumer::connect(self.runtime.connection_file(), Default::default()),
        )
        .await
        .map_err(|_| WireError::Transport)?
        .map_err(|_| WireError::Transport)?;
        decode_call(
            prefrontal_base::route_open::call(
                &consumer,
                target,
                BindIdentity::new("", ""),
                body(op_field, op, params),
                options(),
            )
            .await,
        )
    }

    pub(super) async fn management(&self, module: &str, op: &str, params: Value) -> Result<Value> {
        self.unbound(management(module), "method", op, params).await
    }
}

pub(super) fn management(module: &str) -> RouteTarget {
    RouteTarget::ManagementSurface {
        module_id: module.into(),
    }
}

pub(super) fn body(op_field: &str, op: &str, params: Value) -> Vec<u8> {
    json!({ (op_field): op, "params": params })
        .to_string()
        .into_bytes()
}

pub(super) fn options() -> CallOptions {
    CallOptions {
        timeout: CALL_TIMEOUT,
        ..Default::default()
    }
}

pub(super) fn decode_call(reply: std::result::Result<Vec<u8>, CallError>) -> Result<Value> {
    match reply {
        Ok(bytes) => decode(serde_json::from_slice(&bytes).map_err(|_| WireError::InvalidReply)?),
        Err(CallError::Module(error)) => Err(WireError::module(error)),
        Err(_) => Err(WireError::Transport),
    }
}

pub(super) fn decode(input: Value) -> Result<Value> {
    let object = input.as_object().ok_or(WireError::InvalidReply)?;
    let refusal = |error: &Value| {
        let code = text(&error["code"])?;
        Err(WireError::Refusal {
            code: code.into(),
            detail: detail_with_owner_message(error["detail"].clone(), error["message"].as_str()),
        })
    };
    match (
        object.get("result"),
        object.get("error"),
        object.get("code"),
    ) {
        (Some(result), None, None) if result.is_object() => Ok(result.clone()),
        (None, Some(error), None) => refusal(error),
        (None, None, Some(_)) => refusal(&input),
        (None, None, None) => Ok(input),
        _ => Err(WireError::InvalidReply),
    }
}

pub(super) fn text(value: &Value) -> Result<&str> {
    value
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or(WireError::InvalidReply)
}

pub(super) fn move_list(list: &Value) -> Result<prefrontal_base::harness_move::ports::MoveList> {
    let decoded: prefrontal_base::harness_move::ports::MoveList =
        serde_json::from_value(list.clone()).map_err(|_| WireError::InvalidReply)?;
    text(&list["id"])?;
    let sha256 = text(&list["sha256"])?;
    if sha256.len() != 64 || !sha256.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(WireError::InvalidReply);
    }
    Ok(decoded)
}

#[cfg(test)]
mod tests {
    use super::*;

    mod media;

    #[test]
    fn a_program_that_does_not_know_its_models_yet_is_asked_again() {
        let reply = json!({"error": {"code": "transient",
            "message": "the host can't say yet which models it can select; ask again shortly"}});
        let outcome = decode(reply).unwrap_err().outcome();
        assert!(
            matches!(&outcome, OwnerOutcome::Retry { code, .. } if code == "transient"),
            "{outcome:?}"
        );
    }

    #[test]
    fn keeps_owner_detail_and_bounds_owner_message_on_a_utf8_boundary() {
        let prefix = "a".repeat(1023);
        let reply = json!({"error": {
            "code": "not_allowed", "detail": {"agentId": "agent_existing"},
            "message": format!("{prefix}é"),
        }});
        let OwnerOutcome::Stop { code, detail } = decode(reply).unwrap_err().outcome() else {
            panic!("expected a refusal");
        };
        assert_eq!(code, "not_allowed");
        assert_eq!(
            detail,
            json!({"agentId": "agent_existing", "owner_message": prefix})
        );
    }
}
