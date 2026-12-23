use std::{collections::HashSet, future::Future, sync::Arc, time::Duration};

use prefrontal_core_store::{AlfonsoCoreStore, CoreStoreError};
use subc_client_rs::{CallError, CallOptions};
use subc_protocol::{BindIdentity, ErrorBody, RouteTarget};
use tokio::{
    sync::{watch, Notify},
    task::JoinHandle,
    time::{sleep, timeout},
};

use crate::{catalog_follower::CatalogConsumer, clock::now_ms, core_context::CoreContext};

const PROBE_TIMEOUT: Duration = Duration::from_secs(3);
const RETRY: Duration = Duration::from_secs(1);

pub(crate) struct ModuleWatch(JoinHandle<()>);

impl ModuleWatch {
    pub(crate) fn start(runtime: &tokio::runtime::Handle, ctx: &CoreContext) -> Self {
        let (store, slot, path) = (
            ctx.store.clone(),
            ctx.catalog_consumer.clone(),
            ctx.connection_file.clone(),
        );
        Self(runtime.spawn(async move {
            let (consumer, changes) = loop {
                let connection = timeout(PROBE_TIMEOUT, async {
                    let mut cached = slot.lock().await;
                    if let Some(consumer) = cached.as_ref() {
                        return Ok(consumer.clone());
                    }
                    let consumer =
                        Arc::new(CatalogConsumer::connect(&path, Default::default()).await?);
                    *cached = Some(consumer.clone());
                    Ok::<_, subc_client_rs::ConsumerError>(consumer)
                })
                .await;
                if let Ok(Ok(consumer)) = connection {
                    let changes = consumer.catalog_changes();
                    // Start watching before the first sweep of open items so
                    // later module-list changes can trigger another sweep.
                    if matches!(
                        timeout(PROBE_TIMEOUT, consumer.catalog_list()).await,
                        Ok(Ok(_))
                    ) {
                        break (consumer, changes);
                    }
                }
                sleep(RETRY).await;
            };
            follow_changes(&store, changes, |module_id| {
                let consumer = consumer.clone();
                async move { probe_route(&consumer, module_id).await }
            })
            .await;
        }))
    }
}

impl Drop for ModuleWatch {
    fn drop(&mut self) {
        self.0.abort();
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Verdict {
    Gone,
    Keep,
    Unanswered,
}

fn refusal_verdict(body: &ErrorBody) -> Verdict {
    use subc_protocol::error_codes::{
        is_retryable_route_open_refusal, TARGET_UNAVAILABLE, UNKNOWN_MODULE,
    };
    if matches!(body.code.as_str(), UNKNOWN_MODULE | TARGET_UNAVAILABLE)
        && !is_retryable_route_open_refusal(body)
    {
        Verdict::Gone
    } else {
        Verdict::Keep
    }
}

async fn probe_route(consumer: &CatalogConsumer, module_id: String) -> Verdict {
    let options = CallOptions {
        timeout: PROBE_TIMEOUT,
        ..Default::default()
    };
    let result = timeout(
        PROBE_TIMEOUT,
        crate::route_open::open_route(
            consumer,
            RouteTarget::ManagementSurface { module_id },
            BindIdentity::new(prefrontal_core::MODULE_ID, "awaited-work-module-gone"),
            options,
        ),
    )
    .await;
    match result {
        Ok(Ok(handle)) => {
            let _ = timeout(
                PROBE_TIMEOUT,
                consumer.close_handle(&handle, Default::default()),
            )
            .await;
            Verdict::Keep
        }
        Ok(Err(CallError::Module(body))) => refusal_verdict(&body),
        Ok(Err(error)) => {
            crate::route_open::refusal_body(&error).map_or(Verdict::Unanswered, refusal_verdict)
        }
        Err(_) => Verdict::Unanswered,
    }
}

async fn follow_changes<F: Future<Output = Verdict>>(
    store: &Arc<AlfonsoCoreStore>,
    mut catalog: watch::Receiver<u64>,
    probe: impl Fn(String) -> F,
) {
    let ledger = store.subscribe_awaited_work_probe_changes();
    let changed = Arc::new(Notify::new());
    ledger.set_waker(Arc::new({
        let changed = changed.clone();
        move || changed.notify_one()
    }));
    // The first sweep covers every existing open. Later ledger wakes catch
    // opens that raced a probe, even if they committed after its verdict.
    catalog.borrow_and_update();
    // A ledger wake rechecks unprobed and previously gone modules; a catalog
    // change also invalidates the verdicts that kept items open.
    let mut kept = HashSet::new();
    loop {
        let mut again = false;
        let mut retry = false;
        match store_op(store, AlfonsoCoreStore::awaited_work_modules_to_probe).await {
            Some(modules) => {
                for module in modules {
                    if kept.contains(&module) {
                        continue;
                    }
                    match check_module(store, &module, &probe).await {
                        Check::Keep => {
                            kept.insert(module);
                        }
                        Check::Uncovered => again = true,
                        Check::Retry => retry = true,
                        Check::NoOpen => {}
                    }
                }
            }
            None => retry = true,
        }
        tokio::select! {
            biased;
            event = catalog.changed() => {
                if event.is_err() { return; }
                kept.clear();
            }
            _ = changed.notified() => { ledger.take(); }
            _ = std::future::ready(()), if again => {}
            _ = sleep(RETRY), if retry => {}
        }
    }
}

enum Check {
    NoOpen,
    Keep,
    Uncovered,
    Retry,
}

async fn check_module<F: Future<Output = Verdict>>(
    store: &Arc<AlfonsoCoreStore>,
    module: &str,
    probe: &impl Fn(String) -> F,
) -> Check {
    let module_id = module.to_owned();
    let fence = match store_op(store, move |store| store.awaited_work_probe(&module_id)).await {
        Some(Some(fence)) => fence,
        Some(None) => return Check::NoOpen,
        None => return Check::Retry,
    };
    match probe(module.to_owned()).await {
        Verdict::Keep => Check::Keep,
        Verdict::Unanswered => Check::Retry,
        Verdict::Gone => match store_op(store, move |store| {
            store.apply_awaited_work_gone(fence, now_ms())
        })
        .await
        {
            Some(true) => Check::Uncovered,
            Some(false) => Check::NoOpen,
            None => Check::Retry,
        },
    }
}

async fn store_op<T: Send + 'static>(
    store: &Arc<AlfonsoCoreStore>,
    op: impl FnOnce(&AlfonsoCoreStore) -> Result<T, CoreStoreError> + Send + 'static,
) -> Option<T> {
    let store = store.clone();
    match tokio::task::spawn_blocking(move || op(&store)).await {
        Ok(Ok(value)) => Some(value),
        Ok(Err(error)) => {
            tracing::warn!(%error, "awaited-work module probe store operation failed");
            None
        }
        Err(error) => {
            tracing::warn!(%error, "awaited-work module probe store task failed");
            None
        }
    }
}

#[cfg(test)]
mod tests;
