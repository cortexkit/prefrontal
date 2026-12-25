use std::ops::ControlFlow;

use super::{now_ms, ManagerRuntime, SharedStore};

pub(super) fn spawn(manager: &ManagerRuntime, store: SharedStore) -> tokio::task::JoinHandle<()> {
    manager.spawn_startup_cadence("live_head_attribution_repair", move || {
        let store = store.clone();
        async move {
            match blocking(move || store.repair_live_head_attribution(now_ms() as i64)).await {
                Ok(_) => ControlFlow::Break(()),
                Err(error) => {
                    tracing::warn!(%error, "head session attribution repair failed; the next pass retries missing sessions");
                    ControlFlow::Continue(())
                }
            }
        }
    })
}

async fn blocking<T: Send + 'static>(
    run: impl FnOnce() -> Result<T, prefrontal_core_store::CoreStoreError> + Send + 'static,
) -> Result<T, String> {
    match tokio::task::spawn_blocking(run).await {
        Ok(result) => result.map_err(|err| err.to_string()),
        Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
        Err(error) => Err(error.to_string()),
    }
}
