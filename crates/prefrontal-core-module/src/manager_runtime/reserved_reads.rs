use super::{now_ms, ManagerRuntime, THIRTY_DAYS_MS};
use crate::op_error::ManagerOpError;
use prefrontal_base::worker_describe;
use serde_json::Value;
use subc_protocol::Principal;

impl ManagerRuntime {
    pub async fn dispatch_workspace_document(
        &self,
        principal: Option<&Principal>,
        management_route: bool,
        local_operator: bool,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        crate::workspace_document::authorize(principal, management_route, local_operator)?;
        crate::workspace_document::read(&self.core_ctx.projects_consumer, params).await
    }

    pub fn dispatch_worker_describe(
        &self,
        principal: Option<&Principal>,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        worker_describe::describe(
            &self.store,
            principal,
            params,
            now_ms().saturating_sub(THIRTY_DAYS_MS),
        )
    }
}
