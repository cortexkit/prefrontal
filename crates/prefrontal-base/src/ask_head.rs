//! Resolve plain-ask placement through daemon-attested linked scopes.
use std::time::Duration;

use subc_protocol::scope::{ScopeParent, ScopeStamp, ScopeStatus};

pub const PARENT_LOOKUP_LIMIT: usize = 32;
pub const PARENT_LOOKUP_TIMEOUT: Duration = Duration::from_secs(2);

#[async_trait::async_trait]
pub trait AskHeadScopeReader: Send + Sync {
    async fn parent(&self, parent: &ScopeParent) -> Result<ScopeStamp, String>;
}

#[async_trait::async_trait]
impl AskHeadScopeReader for subc_client_rs::ModuleHandle {
    async fn parent(&self, parent: &ScopeParent) -> Result<ScopeStamp, String> {
        let reply = self
            .scope_describe(parent.owner.clone(), parent.scope_ref.clone())
            .await
            .map_err(|e| e.to_string())?;
        reply
            .scope
            .filter(|stamp| {
                reply.status == ScopeStatus::Live
                    && crate::scope_owner::same_principal(&stamp.owner, &parent.owner)
                    && stamp.scope_ref == parent.scope_ref
                    && stamp.scope_epoch == parent.scope_epoch
            })
            .ok_or_else(|| "parent is not live at its linked epoch".to_string())
    }
}
