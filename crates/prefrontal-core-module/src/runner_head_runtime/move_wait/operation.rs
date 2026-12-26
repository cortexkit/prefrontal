use super::{refuse, ManagerRuntime, POLL};
use serde_json::{json, Value};
use std::time::Duration;
use subc_protocol::ErrorBody;

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    agent_id: String,
}

impl ManagerRuntime {
    pub async fn runner_head_end_account_wait(&self, params: Value) -> Result<Value, ErrorBody> {
        let Request { agent_id } = serde_json::from_value(params)
            .map_err(|_| refuse("invalid_params", "expected an agent_id"))?;
        if agent_id.trim().is_empty() {
            return Err(refuse("invalid_params", "expected an agent_id"));
        }
        if !self
            .store
            .get_agent_row(&agent_id)
            .map_err(|error| refuse("unavailable", error.to_string()))?
            .is_some_and(|agent| agent.role.is_fonso())
        {
            return Err(refuse("unknown_agent", "unknown Fonso"));
        }
        bounded_reply(|| self.end_account_wait(&agent_id, None, false)).await
    }
}

pub(super) async fn bounded_reply<F>(mut attempt: impl FnMut() -> F) -> Result<Value, ErrorBody>
where
    F: std::future::Future<Output = Result<bool, ErrorBody>>,
{
    let ended = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            match attempt().await {
                Ok(ended) => return ended,
                Err(error) => tracing::debug!(code = %error.code, "retrying move cancellation"),
            }
            tokio::time::sleep(POLL).await;
        }
    })
    .await
    .map_err(|_| {
        refuse("busy", "the runner has not ended the account wait")
            .with_detail(json!({"retryable": true}))
    })?;
    Ok(json!({"ended": ended}))
}
