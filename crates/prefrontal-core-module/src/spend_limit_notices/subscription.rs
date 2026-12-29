use super::{decode_page, event_params, Feed, ReadError, EVENTS, SUBSCRIBE};
use crate::catalog_follower::shared_daemon_catalog_consumer;
use crate::manager_runtime::ManagerRuntime;
use cortexkit_role_budget::CONTRACT;
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;
use subc_client_rs::{CallError, CallOptions, CatalogList, SubcConsumer, SubscribeOptions};
use subc_protocol::{BindIdentity, RouteTarget};
use tokio::task::{AbortHandle, JoinSet};

const RETRY: Duration = Duration::from_secs(5);
const RPC_TIMEOUT: Duration = Duration::from_secs(5);

/// Keep the subscription's retry task while a declared owner is coming back.
pub(super) fn present_providers(catalog: &CatalogList) -> BTreeSet<String> {
    catalog
        .modules
        .iter()
        .filter(|entry| {
            crate::catalog_follower::catalog_entry_is_present(entry)
                && entry
                    .capabilities
                    .as_ref()
                    .is_some_and(|caps| caps.provides.iter().any(|id| id == CONTRACT))
        })
        .map(|entry| entry.module_id.clone())
        .collect()
}

/// Scope owner streams to this daemon connection. The catalog watch wakes the
/// follower immediately; older daemons without catalog.watch are polled.
pub async fn follow(runtime: Arc<ManagerRuntime>) {
    let slot = runtime.catalog_consumer();
    let mut tasks = JoinSet::new();
    let mut handles = BTreeMap::<String, AbortHandle>::new();
    loop {
        let Ok(catalog) = shared_daemon_catalog_consumer(runtime.connection_file(), &slot).await
        else {
            tokio::time::sleep(RETRY).await;
            continue;
        };
        let mut changes = catalog.catalog_changes();
        loop {
            while tasks.try_join_next().is_some() {}
            let snapshot = match catalog.watched_catalog() {
                Some(snapshot) if catalog.catalog_watch_open() => Some(snapshot),
                _ => tokio::time::timeout(RPC_TIMEOUT, catalog.catalog_list())
                    .await
                    .ok()
                    .and_then(Result::ok),
            };
            let owners = snapshot
                .as_deref()
                .map(present_providers)
                .unwrap_or_default();
            // Keep no catalog while waiting for the next one.
            let has_snapshot = snapshot.is_some();
            drop(snapshot);
            handles.retain(|owner, task| {
                if owners.contains(owner) && !task.is_finished() {
                    true
                } else {
                    task.abort();
                    false
                }
            });
            for owner in owners {
                handles
                    .entry(owner.clone())
                    .or_insert_with(|| tasks.spawn(follow_owner(runtime.clone(), owner)));
            }
            if catalog.catalog_watch_open() && has_snapshot {
                if changes.changed().await.is_err() {
                    break;
                }
            } else {
                tokio::select! {
                    result = changes.changed() => if result.is_err() { break; },
                    _ = tokio::time::sleep(RETRY) => {},
                }
            }
        }
        tokio::time::sleep(RETRY).await;
    }
}

async fn follow_owner(runtime: Arc<ManagerRuntime>, owner: String) {
    loop {
        if let Err(error) = owner_session(&runtime, &owner).await {
            tracing::warn!(%owner, %error, "Spend-limit watch ended; retrying from the committed cursor");
        }
        tokio::time::sleep(RETRY).await;
    }
}

/// The owner refuses an unknown cursor with `invalid_request` and no detail.
/// The rest of our request is fixed and valid, so with a cursor the code can
/// mean nothing else.
pub(super) fn read_error(error: &CallError, resumes: bool) -> ReadError {
    match error {
        CallError::Module(body) if resumes && body.code == "invalid_request" => {
            ReadError::UnknownCursor
        }
        _ => ReadError::Other(error.to_string()),
    }
}

async fn owner_session(runtime: &ManagerRuntime, owner: &str) -> Result<(), String> {
    // A replacement running under the same module id needs a fresh SDK route.
    let consumer = tokio::time::timeout(
        RPC_TIMEOUT,
        SubcConsumer::connect(runtime.connection_file(), Default::default()),
    )
    .await
    .map_err(|error| error.to_string())?
    .map_err(|error| error.to_string())?;
    let target = RouteTarget::ManagementSurface {
        module_id: owner.into(),
    };
    let request = prefrontal_base::entorhinal_sessions::request_bytes;
    let options = CallOptions {
        timeout: RPC_TIMEOUT,
        ..Default::default()
    };
    // Install first so a crossing during the boot read remains queued on the stream.
    let mut watch = prefrontal_base::route_open::subscribe(
        &consumer,
        target.clone(),
        BindIdentity::new(prefrontal_core::MODULE_ID, "spend-limit-watch"),
        request(SUBSCRIBE, json!({})),
        SubscribeOptions::default(),
    )
    .await
    .map_err(|error| error.to_string())?;
    let route = prefrontal_base::route_open::open_route(
        &consumer,
        target,
        BindIdentity::new(prefrontal_core::MODULE_ID, "spend-limit-events"),
        options.clone(),
    )
    .await
    .map_err(|error| error.to_string())?;
    let feed = Feed {
        store: &runtime.store,
        owner,
    };
    let read = |after: Option<String>| {
        let (consumer, route, options) = (&consumer, &route, options.clone());
        async move {
            let resumes = after.is_some();
            let bytes = consumer
                .request(route, request(EVENTS, event_params(after)), options)
                .await
                .map_err(|error| read_error(&error, resumes))?;
            decode_page(&bytes)
        }
    };
    let mut frame = None;
    loop {
        feed.drain(
            frame.as_deref(),
            read,
            || chrono::Utc::now().timestamp_millis(),
            |id, now| runtime.after_user_notice_send(id, now),
        )
        .await?;
        let Some(bytes) = watch.events().recv().await else {
            return Err(watch
                .closed()
                .await
                .err()
                .map_or_else(|| "stream closed".into(), |error| error.to_string()));
        };
        frame = Some(bytes);
    }
}
