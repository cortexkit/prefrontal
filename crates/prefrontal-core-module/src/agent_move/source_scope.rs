use cortexkit_role_agent_data::errors::ErrorBody;
use prefrontal_base::scope_owner::{self, ScopeWaitError, SCOPE_SYNC_WAIT};
use prefrontal_core_store::{
    agent_move::{MoveScopeRestore, MoveScopeStamp},
    AlfonsoCoreStore,
};

use super::unavailable;

#[subc_client_rs::async_trait]
pub(crate) trait MoveScopeSync: Send + Sync {
    async fn removed(&self, stamp: &MoveScopeStamp) -> Result<(), ScopeWaitError>;
    async fn held(&self, stamp: &MoveScopeStamp) -> Result<(), ScopeWaitError>;
}

pub(super) struct DaemonScopeSync;

#[subc_client_rs::async_trait]
impl MoveScopeSync for DaemonScopeSync {
    async fn removed(&self, stamp: &MoveScopeStamp) -> Result<(), ScopeWaitError> {
        scope_owner::wait_scope_removed(&stamp.scope_ref, SCOPE_SYNC_WAIT).await
    }

    async fn held(&self, stamp: &MoveScopeStamp) -> Result<(), ScopeWaitError> {
        scope_owner::wait_scope_held(&stamp.scope_ref, stamp.scope_epoch, SCOPE_SYNC_WAIT).await
    }
}

fn sync_unavailable(error: impl std::fmt::Display) -> ErrorBody {
    tracing::warn!(%error, "agent move scope sync not confirmed");
    unavailable("This computer hasn't finished updating the Fonso's tool access for the move yet. Try again.")
}

pub(super) async fn remove(
    store: &AlfonsoCoreStore,
    cut: &str,
    sync: &dyn MoveScopeSync,
) -> Result<(), ErrorBody> {
    let Some(stamp) = store
        .unconfirmed_move_scope_removal(cut)
        .map_err(unavailable)?
    else {
        return Ok(());
    };
    if stamp.owner_module_id != scope_owner::own_module_id() {
        return Err(sync_unavailable("source scope owner changed"));
    }
    if let Err(error) = sync.removed(&stamp).await {
        // A concurrent retry may have confirmed removal and started restoring the scope.
        if store
            .unconfirmed_move_scope_removal(cut)
            .map_err(unavailable)?
            .is_some()
        {
            return Err(sync_unavailable(error));
        }
    }
    store
        .confirm_move_scope_removal(cut, &stamp)
        .map_err(unavailable)
}

pub(super) async fn restore(
    store: &AlfonsoCoreStore,
    agent: &str,
    cut: &str,
    now: i64,
    abandoned: bool,
    sync: &dyn MoveScopeSync,
) -> Result<Option<MoveScopeStamp>, ErrorBody> {
    remove(store, cut, sync).await?;
    let stamp = match store
        .stage_move_scope_restore(agent, cut, now, abandoned)
        .map_err(unavailable)?
    {
        MoveScopeRestore::NotNeeded => return Ok(None),
        MoveScopeRestore::Pending => {
            return Err(sync_unavailable(
                "replacement head scope is not ready to publish",
            ))
        }
        MoveScopeRestore::Staged(stamp) => stamp,
    };
    if stamp.owner_module_id != scope_owner::own_module_id() {
        return Err(sync_unavailable("source scope owner changed"));
    }
    sync.held(&stamp).await.map_err(sync_unavailable)?;
    Ok(Some(stamp))
}
