//! Reads which automations come with the abilities people gave their Fonsos,
//! and stores the list for the catalog flow follower.
//!
//! Browser and Computer Use ("cerebellum") holds the grants. Turning an
//! automation off also loses what it remembers, so only a complete list
//! changes anything: a module that is closed, older or failing says nothing
//! about which abilities are on.

use std::{future::Future, sync::Arc, time::Duration};

use prefrontal_base::route_open;
use prefrontal_core_store::{catalog_flow::AbilityFlow, AlfonsoCoreStore};
use serde::Deserialize;
use serde_json::json;
use subc_client_rs::{CallError, CallOptions, CatalogList};
use subc_control::{CatalogEntry, CatalogState};
use subc_protocol::{BindIdentity, RouteTarget};
use tokio::sync::Notify;

use crate::catalog_follower::shared_daemon_catalog_consumer;
use crate::manager_runtime::ManagerRuntime;
use crate::plan_refresh_requests::REQUESTS;

#[cfg(test)]
mod tests;

const MODULE: &str = "cerebellum";
const METHOD: &str = "ability_access.automations";
const TIMEOUT: Duration = Duration::from_secs(10);
const RETRY_INITIAL: Duration = Duration::from_secs(5);
const RETRY_MAX: Duration = Duration::from_secs(5 * 60);
/// Catches a grant change whose event was lost.
const REFRESH: Duration = Duration::from_secs(60 * 60);
const CATALOG_RETRY: Duration = Duration::from_secs(5);

/// Why the list is unknown. A repeat of the same reason is not logged again.
#[derive(Debug, PartialEq, Eq)]
enum Reason {
    /// The module was built before it had this operation.
    OlderModule,
    Refused(String),
    NoAnswer,
    TimedOut,
    Malformed,
    Incomplete,
    NotStored,
}

struct Unknown {
    reason: Reason,
    detail: String,
}

impl Unknown {
    fn new(reason: Reason, detail: impl ToString) -> Self {
        Self {
            reason,
            detail: detail.to_string(),
        }
    }
}

impl From<CallError> for Unknown {
    fn from(error: CallError) -> Self {
        let reason = match &error {
            CallError::Module(body) if body.code == "unknown_method" => Reason::OlderModule,
            CallError::Module(body) => Reason::Refused(body.code.clone()),
            error => route_open::refusal_body(error)
                .map_or(Reason::NoAnswer, |body| Reason::Refused(body.code.clone())),
        };
        Self::new(reason, route_open::describe_call_error(&error))
    }
}

/// Keep the stored list current until the daemon connection closes.
pub async fn follow(manager: Arc<ManagerRuntime>) {
    tokio::join!(
        watch_provider(&manager, &REQUESTS.ability_access),
        follow_list(&manager.store, &REQUESTS.ability_access, || fetch(&manager)),
    );
}

async fn fetch(manager: &ManagerRuntime) -> Result<Vec<u8>, Unknown> {
    let consumer =
        shared_daemon_catalog_consumer(manager.connection_file(), &manager.catalog_consumer())
            .await
            .map_err(|error| Unknown::new(Reason::NoAnswer, error.message))?;
    Ok(route_open::call(
        &consumer,
        RouteTarget::ManagementSurface {
            module_id: MODULE.into(),
        },
        BindIdentity::new(prefrontal_core::MODULE_ID, "ability-automations"),
        json!({"method": METHOD, "params": {}})
            .to_string()
            .into_bytes(),
        CallOptions {
            timeout: TIMEOUT,
            ..Default::default()
        },
    )
    .await?)
}

/// Read now, after each wake and once an hour, one call at a time. `wake`
/// holds at most one permit, so any number of wakes during a call lead to one
/// more call after it.
async fn follow_list<R>(store: &AlfonsoCoreStore, wake: &Notify, read: impl Fn() -> R)
where
    R: Future<Output = Result<Vec<u8>, Unknown>>,
{
    let mut last = None;
    let mut retry = RETRY_INITIAL;
    loop {
        let wait = match update(store, read()).await {
            Ok(()) => {
                last = None;
                retry = RETRY_INITIAL;
                REFRESH
            }
            Err(Unknown { reason, detail }) => {
                let older = reason == Reason::OlderModule;
                if last.as_ref() != Some(&reason) {
                    if older {
                        tracing::debug!("this build of Browser and Computer Use doesn't list the automations of abilities yet");
                    } else {
                        tracing::warn!(?reason, %detail, "could not read which automations come with an ability; the last known list stays");
                    }
                    last = Some(reason);
                }
                if older {
                    // Only a newer build answers differently, and its start
                    // wakes this loop.
                    retry = RETRY_INITIAL;
                    REFRESH
                } else {
                    let wait = retry;
                    retry = (retry * 2).min(RETRY_MAX);
                    wait
                }
            }
        };
        tokio::select! {
            () = wake.notified() => {},
            () = tokio::time::sleep(wait) => {},
        }
    }
}

async fn update(
    store: &AlfonsoCoreStore,
    read: impl Future<Output = Result<Vec<u8>, Unknown>>,
) -> Result<(), Unknown> {
    let reply = tokio::time::timeout(TIMEOUT, read)
        .await
        .map_err(|error| Unknown::new(Reason::TimedOut, error))??;
    let flows = complete_list(&reply)?;
    store
        .replace_ability_flows(&flows)
        .map(|_| ())
        .map_err(|error| Unknown::new(Reason::NotStored, error))
}

fn complete_list(reply: &[u8]) -> Result<Vec<AbilityFlow>, Unknown> {
    #[derive(Deserialize)]
    struct Reply {
        result: Option<List>,
        /// The module puts its own refusals in an ordinary reply.
        outcome: Option<String>,
    }
    #[derive(Deserialize)]
    struct List {
        complete: bool,
        items: Option<Vec<AbilityFlow>>,
    }

    let malformed = |detail: &str| Unknown::new(Reason::Malformed, detail);
    let reply: Reply =
        serde_json::from_slice(reply).map_err(|error| malformed(&error.to_string()))?;
    match (reply.result, reply.outcome) {
        (Some(list), None) if !list.complete => Err(Unknown::new(
            Reason::Incomplete,
            "the module doesn't know every grant right now",
        )),
        (Some(list), None) => list
            .items
            .ok_or_else(|| malformed("a complete list has no items member")),
        (None, Some(outcome)) => Err(Unknown::new(Reason::Refused(outcome), "")),
        _ => Err(malformed("the reply is neither a result nor a refusal")),
    }
}

/// The module's last entry in the daemon's catalog.
#[derive(Default)]
struct Provider(Option<Option<CatalogEntry>>);

impl Provider {
    /// Whether the module is ready again since the last catalog. Any change to
    /// a ready entry counts, because a quick restart can fall between two
    /// catalogs. The first catalog is only a starting point: the list is read
    /// at the start anyway.
    fn is_back(&mut self, catalog: &CatalogList) -> bool {
        let entry = catalog
            .modules
            .iter()
            .find(|entry| entry.module_id == MODULE)
            .cloned();
        let ready = entry.as_ref().is_some_and(|entry| {
            entry.ready && matches!(entry.state, None | Some(CatalogState::Running))
        });
        let changed = self.0.as_ref().is_some_and(|last| *last != entry);
        self.0 = Some(entry);
        ready && changed
    }

    fn observe(&mut self, catalog: &CatalogList, wake: &Notify) {
        if self.is_back(catalog) {
            wake.notify_one();
        }
    }
}

async fn watch_provider(manager: &ManagerRuntime, wake: &Notify) {
    let slot = manager.catalog_consumer();
    let mut provider = Provider::default();
    loop {
        if let Ok(consumer) = shared_daemon_catalog_consumer(manager.connection_file(), &slot).await
        {
            // Subscribe before the first read, so a change during it isn't missed.
            let mut changes = consumer.catalog_changes();
            // Keep no catalog while waiting for the next one.
            let has_baseline = tokio::time::timeout(TIMEOUT, consumer.catalog_list())
                .await
                .is_ok_and(|read| read.map(|catalog| provider.observe(&catalog, wake)).is_ok());
            if has_baseline {
                while changes.changed().await.is_ok() {
                    // No catalog means the daemon connection dropped, which
                    // says nothing about the module.
                    if let Some(catalog) = consumer.watched_catalog() {
                        provider.observe(&catalog, wake);
                    }
                }
            }
        }
        tokio::time::sleep(CATALOG_RETRY).await;
    }
}
