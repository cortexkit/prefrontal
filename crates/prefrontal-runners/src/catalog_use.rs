//! Prefrontal's side of the catalog-use-v1.1 wire protocol.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use prefrontal_core_store::catalog_use::{Candidate, Operation, Outcome, Request, INPUT_TABLES};
use prefrontal_core_store::{AlfonsoCoreStore, CoreStoreError};
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::sync::Notify;

use crate::catalog_blob::CatalogWire;
use crate::catalog_consumer::CatalogConsumer;
use crate::catalog_generation::{decode_result, CatalogRefusal};
use crate::catalog_install::InstalledPackages;

#[cfg(test)]
mod tests;

fn agent(id: &str) -> Value {
    json!({"kind": "agent", "id": id})
}

fn encode(request: &Request) -> (&'static str, Value) {
    let owner = prefrontal_core::MODULE_ID;
    let request_key = &request.key;
    match &request.operation {
        Operation::Set { user, package } | Operation::Clear { user, package } => (
            if matches!(request.operation, Operation::Set { .. }) {
                "catalog.use_set"
            } else {
                "catalog.use_clear"
            },
            json!({"owner": owner, "request_key": request_key, "user": agent(user),
                 "package": package.package, "incarnation": package.incarnation}),
        ),
        Operation::Sync { users, seen } => {
            let uses: Vec<_> = users
                .iter()
                .flat_map(|(user, uses)| {
                    uses.packages().map(move |pkg| json!({
                    "user": agent(user), "package": pkg.package, "incarnation": pkg.incarnation,
                }))
                })
                .collect();
            (
                "catalog.use_sync",
                json!({"owner": owner, "request_key": request_key, "seen": seen,
                "users": users.keys().map(|id| agent(id)).collect::<Vec<_>>(), "uses": uses}),
            )
        }
    }
}

#[derive(Deserialize)]
struct UseReply {
    #[serde(rename = "generation")]
    _generation: u64,
    #[serde(rename = "incarnation")]
    _incarnation: String,
    #[serde(rename = "noop")]
    _noop: bool,
}

#[derive(Deserialize)]
struct UsersDetail {
    users: Vec<UseUser>,
}

#[derive(Deserialize)]
struct UseUser {
    kind: String,
    id: String,
}

fn refused_users(operation: &Operation, detail: Value) -> Option<BTreeSet<String>> {
    let detail = serde_json::from_value::<UsersDetail>(detail).ok()?;
    let users: BTreeSet<_> = detail
        .users
        .into_iter()
        .filter_map(|user| {
            let covered = match operation {
                Operation::Set { user: id, .. } | Operation::Clear { user: id, .. } => {
                    id == &user.id
                }
                Operation::Sync { users, .. } => users.contains_key(&user.id),
            };
            (user.kind == "agent" && covered).then_some(user.id)
        })
        .collect();
    (!users.is_empty()).then_some(users)
}

async fn send(wire: &dyn CatalogWire, request: &Request) -> Outcome {
    let (method, params) = encode(request);
    let reply = wire
        .call(method, params)
        .await
        .and_then(|bytes| decode_result::<UseReply>(&bytes));
    match reply {
        Ok(_) => Outcome::Confirmed,
        Err(CatalogRefusal { code, detail, .. }) => {
            let outcome = match code.as_str() {
                "catalog_unavailable" | "peer_build_too_old" => Outcome::Retry,
                "use_stale" | "package_not_installed" => Outcome::ReadAgain,
                "use_user_not_resident" => refused_users(&request.operation, detail)
                    .map_or(Outcome::Refused, Outcome::NotResident),
                "user_not_found" => refused_users(&request.operation, detail)
                    .map_or(Outcome::Refused, Outcome::Missing),
                _ => Outcome::Refused,
            };
            if outcome == Outcome::Refused {
                tracing::warn!(method, request_key = %request.key, %code, "catalog use report refused");
            }
            outcome
        }
    }
}

pub(crate) async fn follow(
    catalog: &CatalogConsumer,
    store: &AlfonsoCoreStore,
    resolve: impl Fn(&InstalledPackages, &BTreeMap<String, String>, &str) -> Option<Candidate>,
    reread: impl Fn(),
) {
    let changes = store.change_feed().subscribe(Some(INPUT_TABLES));
    let ready = Arc::new(Notify::new());
    let wake = Arc::clone(&ready);
    changes.set_waker(Arc::new(move || wake.notify_one()));
    let mut selections = catalog.install_selection_changes();
    loop {
        changes.take();
        selections.mark_unchanged();
        let retry = match pass(catalog, store, &resolve, &reread).await {
            Ok(Some(deadline)) if deadline <= crate::clock::now_ms() => continue,
            Ok(deadline) => deadline.map(|deadline| {
                Duration::from_millis(deadline.saturating_sub(crate::clock::now_ms()).max(0) as u64)
            }),
            Err(error) => {
                tracing::warn!(%error, "could not recover catalog use reports");
                Some(Duration::from_secs(1))
            }
        };
        tokio::select! {
            _ = async {
                // `ready` may still have a notification for a change that
                // `changes.take()` consumed at the start of the pass.
                while changes.take().is_none() {
                    ready.notified().await;
                }
            } => {},
            _ = selections.changed() => {},
            _ = tokio::time::sleep(retry.unwrap_or_default()), if retry.is_some() => {},
        }
    }
}

async fn pass(
    catalog: &CatalogConsumer,
    store: &AlfonsoCoreStore,
    resolve: &impl Fn(&InstalledPackages, &BTreeMap<String, String>, &str) -> Option<Candidate>,
    reread: &impl Fn(),
) -> Result<Option<i64>, CoreStoreError> {
    let projection = store.catalog_projection_version();
    let Some(locked) = store.catalog_use_lock() else {
        return Ok(None);
    };
    let installed = catalog.installed_packages();
    let candidates = store
        .catalog_use_agents()?
        .into_iter()
        .filter_map(|id| resolve(&installed, &locked, &id))
        .collect();
    store.plan_catalog_uses(&projection, candidates)?;
    if let Some(request) = store.next_catalog_use(crate::clock::now_ms())? {
        let outcome = send(catalog.wire.as_ref(), &request).await;
        let read_again = outcome == Outcome::ReadAgain;
        store.settle_catalog_use(&request.key, outcome, crate::clock::now_ms())?;
        if read_again {
            reread();
        }
    }
    store.next_catalog_use_retry()
}
