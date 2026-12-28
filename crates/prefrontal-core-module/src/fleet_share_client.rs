use std::collections::{hash_map::Entry, HashMap};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures_util::stream::{self, StreamExt};
use prefrontal_core_store::{
    fleet_waits::{Admissions, BoardItem, ItemKey},
    AlfonsoCoreStore,
};
use serde::Serialize;
use serde_json::{json, Value};
use subc_client_rs::{CallError, CallOptions, ConsumerOptions, SubcConsumer};
use subc_protocol::{BindIdentity, RouteTarget};
use tokio::sync::watch;

use crate::{callosum_consumer::remote_providers::RemoteProviders, BoxFuture};

#[cfg(test)]
mod relay_tests;

pub const BOARD_ITEM: &str = "fleet.board_item";
pub const WAITS_ON: &str = "fleet.waits_on";
pub const WORKSPACE_READ: &str = "fleet.workspace_read";
const DEADLINE: Duration = Duration::from_secs(3);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Unavailable {
    Offline,
    Timeout,
    OlderBuild,
    NotShared,
}

impl Unavailable {
    fn from_call(error: CallError) -> Self {
        let body = match &error {
            CallError::Module(body) => Some(body),
            CallError::RouteDead(body) => Some(body.as_ref()),
            _ => prefrontal_base::route_open::refusal_body(&error),
        };
        match body.map(|body| body.code.as_str()) {
            Some("fed_peer_away" | "fed_busy") => Self::Offline,
            Some("fed_target_unavailable" | "unknown_method") => Self::OlderBuild,
            Some("fed_not_exposed") => Self::NotShared,
            _ => Self::Offline,
        }
    }
}

#[derive(Clone, Debug)]
pub struct Peer {
    pub fingerprint: String,
    pub box_id: Option<String>,
    pub name: String,
}

pub trait HolderTarget: Send + Sync {
    fn paired(&self) -> BoxFuture<'_, Result<Vec<Peer>, Unavailable>>;
}

impl HolderTarget for RemoteProviders {
    fn paired(&self) -> BoxFuture<'_, Result<Vec<Peer>, Unavailable>> {
        Box::pin(async {
            self.routing_inventory()
                .await
                .map(|inventory| {
                    inventory
                        .computers()
                        .iter()
                        .map(|row| Peer {
                            fingerprint: row.fingerprint.clone(),
                            box_id: row.box_id.clone(),
                            name: row.name.clone(),
                        })
                        .collect()
                })
                .map_err(|_| Unavailable::Offline)
        })
    }
}

pub trait Route: Send + Sync {
    fn query<'a>(
        &'a self,
        fingerprint: &'a str,
        method: &'static str,
        params: Value,
    ) -> BoxFuture<'a, Result<Value, Unavailable>>;
}

struct ManagementRoute {
    path: PathBuf,
    consumer: tokio::sync::OnceCell<SubcConsumer>,
}

impl Route for ManagementRoute {
    fn query<'a>(
        &'a self,
        fingerprint: &'a str,
        method: &'static str,
        params: Value,
    ) -> BoxFuture<'a, Result<Value, Unavailable>> {
        Box::pin(async move {
            let consumer = self
                .consumer
                .get_or_try_init(|| SubcConsumer::connect(&self.path, ConsumerOptions::default()))
                .await
                .map_err(|_| Unavailable::Offline)?;
            let options = CallOptions {
                timeout: DEADLINE,
                ..Default::default()
            };
            let handle = prefrontal_base::route_open::open_route(
                consumer,
                RouteTarget::ManagementSurface {
                    module_id: format!("fed:{fingerprint}:{}", prefrontal_core::MODULE_ID),
                },
                BindIdentity::new(prefrontal_core::MODULE_ID, "fleet-share"),
                options.clone(),
            )
            .await
            .map_err(Unavailable::from_call)?;
            let body = serde_json::to_vec(&json!({"method":method,"params":params}))
                .expect("share request serializes");
            let bytes = consumer
                .request(&handle, body, options)
                .await
                .map_err(Unavailable::from_call)?;
            let mut reply: Value =
                serde_json::from_slice(&bytes).map_err(|_| Unavailable::Offline)?;
            reply
                .as_object_mut()
                .and_then(|object| object.remove("result"))
                .ok_or(Unavailable::Offline)
        })
    }
}

pub struct Client {
    holder: Arc<dyn HolderTarget>,
    route: Arc<dyn Route>,
    board_refreshes: BoardRefreshes,
}

type BoardRefreshes = Arc<Mutex<HashMap<ItemKey, watch::Sender<()>>>>;

struct BoardRefresh {
    flights: BoardRefreshes,
    key: ItemKey,
}

impl Drop for BoardRefresh {
    fn drop(&mut self) {
        // Closing the watch wakes the periodic pass even if the request timed out.
        self.flights.lock().unwrap().remove(&self.key);
    }
}

impl Client {
    pub fn new(path: PathBuf, inventory: Arc<RemoteProviders>) -> Self {
        Self::with_ports(
            inventory,
            Arc::new(ManagementRoute {
                path,
                consumer: Default::default(),
            }),
        )
    }

    pub fn with_ports(holder: Arc<dyn HolderTarget>, route: Arc<dyn Route>) -> Self {
        Self {
            holder,
            route,
            board_refreshes: Default::default(),
        }
    }

    pub async fn paired(&self) -> Result<Vec<Peer>, Unavailable> {
        tokio::time::timeout(DEADLINE, self.holder.paired())
            .await
            .map_err(|_| Unavailable::Timeout)?
    }

    async fn holder_query(
        &self,
        box_id: Option<&str>,
        method: &'static str,
        params: Value,
    ) -> Result<Value, Unavailable> {
        let box_id = box_id.ok_or(Unavailable::Offline)?;
        tokio::time::timeout(DEADLINE, async {
            let peers = self.holder.paired().await?;
            let peer = by_box(&peers, box_id).ok_or(Unavailable::Offline)?;
            self.route.query(&peer.fingerprint, method, params).await
        })
        .await
        .map_err(|_| Unavailable::Timeout)?
    }

    pub async fn workspace(
        &self,
        box_id: Option<&str>,
        agent: &str,
        view: &str,
    ) -> Result<Value, Unavailable> {
        let value = self
            .holder_query(
                box_id,
                WORKSPACE_READ,
                json!({"agent_id":agent,"view":view}),
            )
            .await?;
        let valid = match view {
            "board" => value["board"].is_object(),
            "work" => value["items"].is_array() && value["waiting"].is_array(),
            "asks" => value["asks"].is_array(),
            _ => false,
        };
        valid.then_some(value).ok_or(Unavailable::Offline)
    }

    pub async fn board_item(&self, key: &ItemKey) -> Result<BoardItem, Unavailable> {
        let mut reply = self
            .holder_query(
                key.box_id.as_deref(),
                BOARD_ITEM,
                json!({"owner_agent_id":key.owner_agent_id,"item_id":key.item_id}),
            )
            .await?;
        serde_json::from_value(reply["item"].take()).map_err(|_| Unavailable::Offline)
    }

    pub async fn waits_on(&self, peer: &Peer, agent: &str) -> Result<Vec<Value>, Unavailable> {
        let mut reply = tokio::time::timeout(
            DEADLINE,
            self.route
                .query(&peer.fingerprint, WAITS_ON, json!({"agent_id":agent})),
        )
        .await
        .map_err(|_| Unavailable::Timeout)??;
        serde_json::from_value(reply["waits"].take()).map_err(|_| Unavailable::Offline)
    }

    pub async fn admit_board_waits<'a>(
        &self,
        store: &AlfonsoCoreStore,
        links: impl Iterator<Item = &'a str>,
    ) -> Admissions {
        // The claim key is checked again inside the write transaction. A reply
        // from the previous holder must not authorize the wait after a move.
        let keys: std::collections::HashSet<_> = links
            .filter_map(|link| store.remote_board_wait_key(link).ok().flatten())
            .collect();
        let mut queries = stream::iter(keys)
            .map(|key| async move {
                let started = Instant::now();
                let item = self.board_item(&key).await.ok();
                store.cache_remote_board_wait(key.clone(), started, item);
                (key, item)
            })
            .buffer_unordered(16);
        let mut admitted = Admissions::default();
        let _ = tokio::time::timeout(DEADLINE, async {
            while let Some((key, item)) = queries.next().await {
                if let Some(item) = item {
                    admitted.insert(key, item);
                }
            }
        })
        .await;
        admitted
    }

    pub async fn refresh_board_waits(&self, store: &AlfonsoCoreStore, owner: Option<&str>) {
        self.refresh_keys(store, board_keys(store, owner)).await;
    }

    pub fn start_board_wait_refresh(
        self: &Arc<Self>,
        store: &Arc<AlfonsoCoreStore>,
        owners: Vec<String>,
    ) {
        if owners.is_empty() {
            return;
        }
        let client = self.clone();
        let store = store.clone();
        tokio::spawn(async move {
            let reader = store.clone();
            let keys = tokio::task::spawn_blocking(move || {
                match reader.remote_board_waits_for_owners(&owners) {
                    Ok(results) => results.into_iter().flat_map(board_keys_or_warn).collect(),
                    Err(error) => board_keys_or_warn(Err(error)),
                }
            })
            .await;
            if let Ok(keys) = keys {
                client.refresh_keys(&store, keys).await;
            }
        });
    }

    fn refresh_keys<'a>(
        &'a self,
        store: &'a AlfonsoCoreStore,
        keys: Vec<ItemKey>,
    ) -> BoxFuture<'a, ()> {
        let (pending, waiting) = {
            let mut flights = self.board_refreshes.lock().unwrap();
            let mut pending = Vec::new();
            let mut waiting = Vec::new();
            for key in keys {
                if store.remote_board_wait_is_cached(&key) {
                    continue;
                }
                match flights.entry(key.clone()) {
                    Entry::Occupied(entry) => waiting.push(entry.get().subscribe()),
                    Entry::Vacant(entry) => {
                        entry.insert(watch::channel(()).0);
                        pending.push(BoardRefresh {
                            flights: self.board_refreshes.clone(),
                            key,
                        });
                    }
                }
            }
            (pending, waiting)
        };
        Box::pin(async move {
            let refresh = async {
                let mut pending = pending.into_iter();
                let mut running = stream::FuturesUnordered::new();
                for flight in pending.by_ref().take(16) {
                    running.push(self.refresh_item(store, flight));
                }
                while running.next().await.is_some() {
                    if let Some(flight) = pending.next() {
                        running.push(self.refresh_item(store, flight));
                    }
                }
            };
            let existing =
                futures_util::future::join_all(waiting.into_iter().map(wait_for_refresh));
            // A board with many refs does not get a fresh deadline for each wave.
            let _ =
                tokio::time::timeout(DEADLINE, futures_util::future::join(refresh, existing)).await;
        })
    }

    async fn refresh_item(&self, store: &AlfonsoCoreStore, flight: BoardRefresh) {
        let started = Instant::now();
        let item = self.board_item(&flight.key).await.ok();
        store.cache_remote_board_wait(flight.key.clone(), started, item);
        drop(flight);
    }
}

async fn wait_for_refresh(mut flight: watch::Receiver<()>) {
    let _ = flight.changed().await;
}

fn board_keys(store: &AlfonsoCoreStore, owner: Option<&str>) -> Vec<ItemKey> {
    board_keys_or_warn(store.remote_board_waits(owner))
}

fn board_keys_or_warn(
    result: Result<Vec<ItemKey>, prefrontal_core_store::CoreStoreError>,
) -> Vec<ItemKey> {
    match result {
        Ok(keys) => keys,
        Err(error) => {
            tracing::warn!(%error, "could not read remote board waits");
            Vec::new()
        }
    }
}

fn by_box<'a>(peers: &'a [Peer], box_id: &str) -> Option<&'a Peer> {
    if box_id.len() != 32 || !box_id.bytes().all(|c| c.is_ascii_hexdigit()) {
        return None;
    }
    let mut matching = peers
        .iter()
        .filter(|peer| peer.box_id.as_deref() == Some(box_id));
    let peer = matching.next()?;
    matching.next().is_none().then_some(peer)
}
