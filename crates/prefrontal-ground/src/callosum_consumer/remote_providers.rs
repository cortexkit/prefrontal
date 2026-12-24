//! The paired computer inventory from Callosum's local management surface.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::{Arc, RwLock};

use chrono::{DateTime, Utc};
use cortexkit_role_llm_runner::tool_routes::{RouteValue, ToolRoutes};
use serde::{Deserialize, Deserializer};
use serde_json::json;
use serde_json::value::RawValue;
use subc_client_rs::{CallOptions, ConsumerOptions, SubcConsumer, SubscribeOptions};
use subc_protocol::{BindIdentity, RouteTarget};

use super::{CALLOSUM_MODULE_ID, CALL_TIMEOUT};

pub const READ: &str = "callosum.remote_providers_read";
const WATCH: &str = "callosum.remote_providers_watch";
const MAX_ROUTE_VALUES: usize = 32;
const MAX_NAME_BYTES: usize = 64;

#[derive(Debug, Deserialize)]
pub struct Computer {
    pub fingerprint: String,
    #[serde(default)]
    pub box_id: Option<String>,
    pub name: String,
    pub reachable: bool,
    pub modules: Vec<String>,
    #[serde(
        default,
        rename = "away_since_ms",
        deserialize_with = "decode_away_since"
    )]
    pub away_since: Option<DateTime<Utc>>,
}

fn decode_away_since<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<DateTime<Utc>>, D::Error> {
    // Read the raw field so even JSON numbers outside serde_json's numeric range can be ignored.
    let raw = <&RawValue>::deserialize(deserializer)?;
    let timestamp = serde_json::from_str::<String>(raw.get())
        .ok()
        .filter(|ms| ms.bytes().all(|byte| byte.is_ascii_digit()))
        .and_then(|ms| ms.parse().ok())
        .and_then(DateTime::from_timestamp_millis);
    if timestamp.is_none() {
        tracing::debug!("Ignoring malformed Callosum remote provider away_since_ms");
    }
    Ok(timestamp)
}

#[derive(Debug, Deserialize)]
pub struct Inventory {
    version: String,
    pub computers: Vec<Computer>,
}

impl Inventory {
    pub fn computers(&self) -> &[Computer] {
        &self.computers
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, String> {
        let mut snapshot: Self =
            serde_json::from_slice(bytes).map_err(|error| error.to_string())?;
        if snapshot.version.parse::<u64>().is_err()
            || snapshot.computers.iter().any(|computer| {
                computer.fingerprint.len() != 32
                    || !computer
                        .fingerprint
                        .bytes()
                        .all(|byte| byte.is_ascii_hexdigit())
            })
        {
            return Err("invalid Callosum remote providers snapshot".into());
        }
        snapshot
            .computers
            .sort_by(|a, b| a.fingerprint.cmp(&b.fingerprint));
        Ok(snapshot)
    }

    /// Names must identify exactly one peer, even if only one shares a given provider.
    pub fn unambiguous_computers(&self) -> impl Iterator<Item = &Computer> {
        let mut names = BTreeSet::new();
        let mut duplicates = BTreeSet::new();
        for computer in &self.computers {
            if !names.insert(computer.name.as_str()) && duplicates.insert(computer.name.as_str()) {
                tracing::warn!(machine = %computer.name, "Ignoring paired computers with a duplicate name");
            }
        }
        self.computers
            .iter()
            .filter(move |computer| !duplicates.contains(computer.name.as_str()))
    }

    fn same_routes(&self, other: &Self) -> bool {
        self.computers.len() == other.computers.len()
            && self.computers.iter().zip(&other.computers).all(|(a, b)| {
                a.fingerprint == b.fingerprint && a.name == b.name && a.modules == b.modules
            })
    }

    /// Only runner heads call this. All filtering of individual tools belongs to the runner.
    pub fn tool_routes(&self) -> BTreeMap<String, ToolRoutes> {
        let mut routes = BTreeMap::new();
        for computer in self
            .unambiguous_computers()
            .filter(|computer| (1..=MAX_NAME_BYTES).contains(&computer.name.len()))
        {
            for provider in computer.modules.iter().collect::<BTreeSet<_>>() {
                let group = routes.entry(provider.clone()).or_insert_with(|| {
                    ToolRoutes::new(
                        "machine",
                        "Run this tool on another computer in your fleet: give that computer's name, as the machines tool lists it. Leave it out to run here. Paths resolve against that computer's own checkout of this project. A computer that is away refuses the call at once.",
                        Vec::new(),
                    )
                });
                if group.values.len() < MAX_ROUTE_VALUES {
                    group.values.push(RouteValue::new(
                        &computer.name,
                        format!("fed:{}:{provider}", computer.fingerprint),
                    ));
                }
            }
        }
        routes
    }
}

/// The watched provider inventory drives routing. `machines` reads computer status fresh.
pub struct RemoteProviders {
    connection_file: PathBuf,
    latest: RwLock<Option<Arc<Inventory>>>,
}

impl RemoteProviders {
    pub fn new(connection_file: PathBuf) -> Self {
        Self {
            connection_file,
            latest: RwLock::new(None),
        }
    }

    pub async fn routing_inventory(&self) -> Result<Arc<Inventory>, String> {
        if let Some(snapshot) = self.latest.read().expect("inventory lock poisoned").clone() {
            return Ok(snapshot);
        }
        self.read().await.map(Arc::new)
    }

    pub async fn read(&self) -> Result<Inventory, String> {
        let result = tokio::time::timeout(CALL_TIMEOUT, async {
            let consumer = self.connect().await?;
            let bytes = crate::route_open::call(
                &consumer,
                target(),
                identity(),
                request(READ),
                CallOptions {
                    timeout: CALL_TIMEOUT,
                    ..Default::default()
                },
            )
            .await
            .map_err(|error| format!("{READ}: {error}"))?;
            Inventory::decode(&bytes)
        })
        .await;
        result.map_err(|_| format!("{READ} timed out"))?
    }

    pub async fn watch(&self, on_change: impl Fn()) -> Result<(), String> {
        let (mut stream, _consumer) = tokio::time::timeout(CALL_TIMEOUT, async {
            let consumer = self.connect().await?;
            let stream = crate::route_open::subscribe(
                &consumer,
                target(),
                identity(),
                request(WATCH),
                SubscribeOptions::default(),
            )
            .await
            .map_err(|error| format!("{WATCH}: {error}"))?;
            Ok::<_, String>((stream, consumer))
        })
        .await
        .map_err(|_| format!("{WATCH} timed out"))??;
        while let Some(bytes) = stream.events().recv().await {
            if self.publish(Inventory::decode(&bytes)?) {
                on_change();
            }
        }
        Ok(())
    }

    fn publish(&self, snapshot: Inventory) -> bool {
        let mut latest = self.latest.write().expect("inventory lock poisoned");
        let changed = latest
            .as_ref()
            .is_none_or(|before| !before.same_routes(&snapshot));
        // Status changes update the stored inventory but do not count as route changes.
        *latest = Some(Arc::new(snapshot));
        changed
    }

    pub fn clear(&self) {
        *self.latest.write().expect("inventory lock poisoned") = None;
    }

    async fn connect(&self) -> Result<SubcConsumer, String> {
        SubcConsumer::connect(&self.connection_file, ConsumerOptions::default())
            .await
            .map_err(|error| format!("connect Callosum remote providers consumer: {error}"))
    }
}

fn target() -> RouteTarget {
    RouteTarget::ManagementSurface {
        module_id: CALLOSUM_MODULE_ID.to_owned(),
    }
}

fn identity() -> BindIdentity {
    BindIdentity::new(prefrontal_core::MODULE_ID, "callosum-remote-providers")
}

pub fn request(method: &str) -> Vec<u8> {
    serde_json::to_vec(&json!({"method": method, "params": {}})).expect("request serializes")
}

#[cfg(test)]
mod tests;
