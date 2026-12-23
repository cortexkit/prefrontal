//! Tells the daemon when prefrontal can take its first request.
//!
//! Prefrontal has to register before it can open its store, because the
//! daemon's reply to the registration names that store. It therefore registers
//! as not ready and says so again, once, when startup is over. In between the
//! daemon itself answers `route.open` with the retryable `module_warming`.

use std::sync::Arc;
use std::time::Duration;

use subc_client_rs::{CatalogUpdateError, ModuleHandle};
use subc_protocol::manifest::{ModuleManifest, ProviderRole};

use crate::{CoreHandler, ProjectsRegistryConfig};

const FIRST_RETRY: Duration = Duration::from_millis(100);
const LAST_RETRY: Duration = Duration::from_secs(30);

/// The manifest a starting process registers with. `--print-manifest` keeps
/// printing the plain manifest: readiness is a state of one running process.
///
/// This is the only place that says `ready: false`. After a daemon live upgrade
/// the SDK registers again with the manifest the old daemon last accepted, so a
/// prefrontal that was ready registers as ready.
pub(crate) fn starting_manifest(
    module_id: &str,
    projects_registry: &ProjectsRegistryConfig,
) -> ModuleManifest {
    let mut manifest = crate::manifest(module_id, projects_registry);
    manifest.ready = Some(false);
    manifest
}

impl CoreHandler {
    /// Send `ready: true`, and keep trying until the daemon has accepted it.
    ///
    /// Runs on its own task: a refusal must not hold up the rest of the
    /// process, and the serving loop has to go on reading the daemon's reply.
    pub(crate) fn declare_ready(&self, handle: &ModuleHandle) {
        let inner = Arc::downgrade(&self.inner);
        let retry_now = Arc::clone(&self.inner.live_upgrade.reconnected);
        let handle = handle.clone();
        let provides =
            crate::manifest(&self.inner.module_id, &self.inner.projects_registry).provides;
        tokio::spawn(async move {
            let mut delay = FIRST_RETRY;
            loop {
                let Err(error) = send_ready(&handle, &provides).await else {
                    return;
                };
                // Once the process has decided to exit, nothing waits for it.
                if !inner
                    .upgrade()
                    .is_some_and(|inner| inner.live_upgrade.decision().is_none())
                {
                    return;
                }
                tracing::warn!(%error, "catalog.update with ready: true failed; it is sent again");
                if matches!(error, CatalogUpdateError::NotSupported) {
                    // Only another daemon can offer the operation.
                    retry_now.notified().await;
                    continue;
                }
                // An update lost with its connection leaves the SDK's manifest
                // at `ready: false`, so the resumed connection registers as not
                // ready. Don't wait out the delay there.
                tokio::select! {
                    () = tokio::time::sleep(delay) => {}
                    () = retry_now.notified() => {}
                }
                delay = (delay * 2).min(LAST_RETRY);
            }
        });
    }
}

async fn send_ready(
    handle: &ModuleHandle,
    provides: &[ProviderRole],
) -> Result<(), CatalogUpdateError> {
    match handle.set_ready(true).await {
        // After a reply that timed out or couldn't be read, the SDK no longer
        // knows which roles the daemon has and refuses to repeat them. Sending
        // the roles themselves settles that.
        Err(CatalogUpdateError::Protocol(_)) => {
            handle.catalog_update(provides.to_vec()).await?;
            handle.set_ready(true).await
        }
        sent => sent,
    }
}
