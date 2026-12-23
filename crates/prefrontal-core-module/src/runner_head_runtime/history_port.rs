use std::sync::Arc;

use serde_json::Value;
use subc_client_rs::{async_trait, CallError, CallOptions, CloseRouteOptions, RouteHandle};

use super::{refuse, CatalogConsumer, HistoryPort};

pub(super) struct OpenHistoryPort {
    pub(super) consumer: Arc<CatalogConsumer>,
    pub(super) handle: RouteHandle,
    pub(super) options: CallOptions,
}

#[async_trait]
impl HistoryPort for OpenHistoryPort {
    async fn call(&self, method: &str, body: Value) -> Result<Value, CallError> {
        let body = crate::message_marks::wire_body(method, body).map_err(|error| {
            CallError::Module(refuse("runner_head_not_sent", error.to_string()))
        })?;
        let reply = self
            .consumer
            .request(&self.handle, body, self.options.clone())
            .await;
        if reply.as_ref().is_err_and(CallError::is_route_dead) {
            // The next open must not reuse the SDK's cached handle.
            let _ = self
                .consumer
                .close_handle(&self.handle, CloseRouteOptions::default())
                .await;
        }
        let bytes = reply?;
        cortexkit_role_llm_runner::wire::read_reply::<Value>(&bytes).map_err(|error| {
            CallError::Module(refuse(
                "runner_head_reply_invalid",
                format!("{method} answered in an unexpected shape: {error}"),
            ))
        })
    }
}
