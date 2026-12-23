use super::{health, now_ms, Maintenance, MAINTENANCE_INTERVAL};
use prefrontal_core_store::{
    bus_outbox::BusStoreHealth, change_feed::ChangeSubscription, AlfonsoCoreStore, CoreStoreError,
};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{task::JoinHandle, time::Instant};

const REFRESH_TICK: Duration = Duration::from_secs(1);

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
        let sweep_expiry = maintenance.lock().unwrap().reserve_expiry_sweep(now);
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

pub(super) async fn run(
    store: Arc<AlfonsoCoreStore>,
    maintenance: Arc<Mutex<Maintenance>>,
    health: health::SharedHealth,
) {
    let mut refresh = StoreHealthRefresh::new(&store);
    loop {
        refresh
            .tick(&maintenance, &health, Instant::now(), now_ms(), |actions| {
                let store = Arc::clone(&store);
                tokio::task::spawn_blocking(move || {
                    actions.run(|| store.bus_health(), || expire(&store, now_ms()))
                })
            })
            .await;
        tokio::time::sleep(REFRESH_TICK).await;
    }
}

#[cfg(test)]
#[path = "store_health_tests.rs"]
mod tests;
