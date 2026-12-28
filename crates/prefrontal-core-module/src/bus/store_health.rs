use super::{health, now_ms, peer_consumer::backoff, Maintenance, MAINTENANCE_INTERVAL};
use prefrontal_core_store::{
    bus_outbox::BusStoreHealth, change_feed::ChangeSubscription, inbox::PeerRepair,
    AlfonsoCoreStore, CoreStoreError,
};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{task::JoinHandle, time::Instant};

const REFRESH_TICK: Duration = Duration::from_secs(1);
const PEER_REPAIR_INTERVAL: Duration = Duration::from_secs(60);

type RefreshResult = (
    Option<Result<BusStoreHealth, CoreStoreError>>,
    Result<(), String>,
);

struct RefreshActions {
    read_health: bool,
    sweep_expiry: bool,
}

impl RefreshActions {
    fn run(
        self,
        read: impl FnOnce() -> Result<BusStoreHealth, CoreStoreError>,
        sweep: impl FnOnce() -> Result<(), String>,
    ) -> RefreshResult {
        let expiry = if self.sweep_expiry { sweep() } else { Ok(()) };
        (self.read_health.then(read), expiry)
    }
}

struct StoreHealthRefresh {
    changes: ChangeSubscription,
    last_refresh: Option<Instant>,
    quarantine_expiry_ms: Option<i64>,
}

impl StoreHealthRefresh {
    fn new(store: &AlfonsoCoreStore) -> Self {
        Self {
            changes: store.change_feed().subscribe(Some(&[
                // Watching bus_outbox would put triggers on a hot table and wake
                // this refresh on every publish. Backlog can lag by one interval.
                "bus_quarantine",
                "wake_fire_tombstone",
                "room_hub_reseed",
                // The agent view takes IDs and terminal timestamps from the replica.
                "agent",
                "agent_identity_replica_agent",
            ])),
            last_refresh: None,
            quarantine_expiry_ms: None,
        }
    }

    fn due(&self, now: Instant, wall_ms: i64) -> bool {
        let changed = self.changes.take().is_some();
        changed
            || self
                .last_refresh
                .is_none_or(|last| now - last >= MAINTENANCE_INTERVAL)
            || self
                .quarantine_expiry_ms
                .is_some_and(|expiry| wall_ms >= expiry)
    }

    async fn tick(
        &mut self,
        maintenance: &Mutex<Maintenance>,
        health: &health::SharedHealth,
        now: Instant,
        wall_ms: i64,
        dispatch: impl FnOnce(RefreshActions) -> JoinHandle<RefreshResult>,
    ) {
        let read_health = self.due(now, wall_ms);
        let (sweep_expiry, peer_admissions) = {
            let mut maintenance = maintenance.lock().unwrap();
            (
                maintenance.reserve_expiry_sweep(now),
                maintenance.peer_hourly_count(now),
            )
        };
        if let Some(peer_admissions) = peer_admissions {
            tracing::info!(peer_admissions, "hourly peer reader admission summary");
        }
        if !read_health && !sweep_expiry {
            return;
        }

        let result = dispatch(RefreshActions {
            read_health,
            sweep_expiry,
        })
        .await;
        if sweep_expiry && result.as_ref().map_or(true, |(_, expiry)| expiry.is_err()) {
            // A failed sweep gets another chance on the next one-second tick.
            maintenance.lock().unwrap().expiry.next = None;
        }
        match result {
            Ok((snapshot, expiry)) => {
                let mut h = health.lock().unwrap();
                match snapshot {
                    Some(Ok(snapshot)) => {
                        self.last_refresh = Some(now);
                        self.quarantine_expiry_ms = snapshot.next_quarantine_expiry_ms;
                        h.store = snapshot;
                    }
                    Some(Err(error)) => {
                        // Retry even if the change notification has been consumed.
                        self.last_refresh = None;
                        h.last_error = Some(error.to_string());
                    }
                    None => {}
                }
                if let Err(error) = expiry {
                    h.last_error = Some(error);
                }
            }
            Err(_) if read_health => self.last_refresh = None,
            Err(_) => {}
        }
    }
}

fn expire(store: &AlfonsoCoreStore, now: i64) -> Result<(), String> {
    let expired = store.expire_agent_deliveries(now);
    // Shared posts need the same five-minute grace as room delivery health.
    // Sweep even during an outage, when no hub echo or publisher can wake us.
    let noticed = store.hub_room_notice_delayed_posts(now, health::ROOM_CONSUMER_GRACE_MS);
    expired
        .map(|_| ())
        .map_err(|error| error.to_string())
        .and(noticed.map_err(|error| error.to_string()))
}

#[derive(Default)]
struct PeerRepairs {
    next: Option<Instant>,
    refused: HashMap<(String, String), (Instant, u64)>,
}

impl PeerRepairs {
    fn run(
        &mut self,
        store: &AlfonsoCoreStore,
        now: Instant,
        wall: i64,
    ) -> Result<(), CoreStoreError> {
        if self.next.is_some_and(|next| now < next) {
            return Ok(());
        }
        self.next = Some(now + PEER_REPAIR_INTERVAL);
        let candidates = store.unfiled_peer_deliveries(wall)?;
        let mut old = std::mem::take(&mut self.refused);
        for (agent, id, queued_at) in candidates {
            let key = (agent, id);
            let mut attempts = 0;
            if let Some((retry_at, count)) = old.remove(&key) {
                if now < retry_at {
                    self.refused.insert(key, (retry_at, count));
                    continue;
                }
                attempts = count;
            }
            match store.repair_peer_delivery(&key.0, &key.1, wall) {
                Ok(PeerRepair::Admitted) => {
                    tracing::warn!(
                        delivery_id = %key.1,
                        age_ms = wall.saturating_sub(queued_at),
                        "repaired missing peer inbox item"
                    );
                }
                Ok(PeerRepair::Refused) => {
                    let attempts = attempts.saturating_add(1);
                    self.refused
                        .insert(key, (now + backoff(attempts), attempts));
                }
                Ok(PeerRepair::Skipped) => {}
                Err(error) => {
                    self.refused.extend(old);
                    return Err(error);
                }
            }
        }
        Ok(())
    }
}

pub(super) async fn run(
    store: Arc<AlfonsoCoreStore>,
    maintenance: Arc<Mutex<Maintenance>>,
    health: health::SharedHealth,
) {
    let mut refresh = StoreHealthRefresh::new(&store);
    let repairs = Arc::new(Mutex::new(PeerRepairs::default()));
    loop {
        refresh
            .tick(&maintenance, &health, Instant::now(), now_ms(), |actions| {
                let store = Arc::clone(&store);
                let repairs = Arc::clone(&repairs);
                tokio::task::spawn_blocking(move || {
                    actions.run(
                        || store.bus_health(),
                        || {
                            let wall = now_ms();
                            expire(&store, wall)?;
                            repairs
                                .lock()
                                .unwrap()
                                .run(&store, Instant::now(), wall)
                                .map_err(|error| error.to_string())
                        },
                    )
                })
            })
            .await;
        tokio::time::sleep(REFRESH_TICK).await;
    }
}

#[cfg(test)]
#[path = "store_health_tests.rs"]
mod tests;
