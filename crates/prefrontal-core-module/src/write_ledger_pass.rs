//! The minutely pass over the write ledger: add the counted writes, then delete
//! the rows that are older than a week.

use std::sync::Arc;
use std::time::Duration;

use prefrontal_core_store::{AlfonsoCoreStore, CoreStoreError};

/// How long other writes have the store to themselves between two batches of
/// deletions.
const PAUSE: Duration = Duration::from_millis(100);

pub(crate) async fn run(store: Arc<AlfonsoCoreStore>) {
    // A pass that didn't add its counts keeps them for the next minute.
    let _ = blocking(&store, AlfonsoCoreStore::fold_write_ledger).await;
    loop {
        match blocking(&store, AlfonsoCoreStore::prune_write_ledger).await {
            Some(Ok(true)) => tokio::time::sleep(PAUSE).await,
            Some(Ok(false)) | None => return,
            Some(Err(error)) => {
                tracing::warn!(%error, "old write counts couldn't be deleted; the next minute tries again");
                return;
            }
        }
    }
}

/// Run `work` off the async threads. `None` when the runtime is stopping.
async fn blocking(
    store: &Arc<AlfonsoCoreStore>,
    work: fn(&AlfonsoCoreStore) -> Result<bool, CoreStoreError>,
) -> Option<Result<bool, CoreStoreError>> {
    let store = Arc::clone(store);
    match tokio::task::spawn_blocking(move || work(&store)).await {
        Ok(result) => Some(result),
        // Re-raise a panic from the blocking pool so the pass records it.
        Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
        Err(_) => None,
    }
}
