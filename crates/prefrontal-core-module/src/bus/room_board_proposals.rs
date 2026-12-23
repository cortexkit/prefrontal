use std::sync::Arc;
use std::time::Duration;

use prefrontal_base::bus::room_hub::RoomHubChanges;
use prefrontal_core_store::{room_hub::RoomHubPass, AlfonsoCoreStore};
use tokio::time::Instant;

use crate::manager_runtime::ManagerRuntime;

const BATCH: usize = 32;

pub(super) async fn run(store: Arc<AlfonsoCoreStore>, manager: Arc<ManagerRuntime>) {
    let changes = RoomHubChanges::new(&store, RoomHubPass::BoardProposals);
    loop {
        changes.begin_pass();
        match dispatch(&store, &manager).await {
            Ok(true) => continue,
            Ok(false) => {
                changes
                    .wait_until(Instant::now() + RoomHubChanges::BACKSTOP)
                    .await;
            }
            Err(error) => {
                tracing::warn!(%error, "room board proposals failed; retrying queued posts");
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }
    }
}

async fn dispatch(store: &Arc<AlfonsoCoreStore>, manager: &ManagerRuntime) -> Result<bool, String> {
    let reader = Arc::clone(store);
    let posts = tokio::task::spawn_blocking(move || reader.pending_room_board_posts(BATCH))
        .await
        .map_err(|error| error.to_string())?
        .map_err(|error| error.to_string())?;
    if posts.is_empty() {
        return Ok(false);
    }
    let modules = if posts.iter().any(|post| post.needs_module_catalog()) {
        match manager.daemon_catalog_modules().await {
            Ok(modules) => modules,
            Err(error) => {
                tracing::debug!(error = %error.message, "room board proposals using only built-in module names");
                Vec::new()
            }
        }
    } else {
        Vec::new()
    };
    let now = super::now_ms();
    let store = Arc::clone(store);
    tokio::task::spawn_blocking(move || {
        let module_ids = modules
            .iter()
            .filter_map(|module| module["module_id"].as_str())
            .collect::<Vec<_>>();
        for post in posts {
            store.propose_room_board_updates(&post, &module_ids, now)?;
        }
        Ok::<_, prefrontal_core_store::CoreStoreError>(true)
    })
    .await
    .map_err(|error| error.to_string())?
    .map_err(|error| error.to_string())
}
