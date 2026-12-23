use super::health::SharedHealth;
use async_nats::connection::State;
use cortexkit_bus_client::{
    ConnectionState as HubConnectionState, Error as BusClientError, HubUnavailableReason,
};
use cortexkit_bus_nats::NatsConnectionState;
use std::{
    future::Future,
    time::{Duration, Instant},
};
use tokio::sync::watch;

pub(super) type SocketStates = watch::Receiver<NatsConnectionState>;

pub(super) struct ClientSocket;

impl ClientSocket {
    pub(super) fn failed(self, health: &SharedHealth) {
        health.lock().unwrap().bus_client.failed(Instant::now());
    }

    pub(super) fn clear(self, health: &SharedHealth) {
        health.lock().unwrap().bus_client.clear();
    }

    fn observe(health: &SharedHealth, state: NatsConnectionState) {
        let mut snapshot = health.lock().unwrap();
        match state {
            NatsConnectionState::Connected => {
                snapshot.connected = true;
                snapshot.bus_client.clear();
            }
            NatsConnectionState::Disconnected => {
                snapshot.connected = false;
                snapshot.bus_client.failed(Instant::now());
            }
            // async-nats also emits Closed for an intentional drain.
            _ => {}
        }
    }

    /// Observe async-nats reconnects even while the serving future is waiting for I/O.
    /// The watcher is scoped to this socket, so a replaced client's events
    /// cannot change the new client's health.
    pub(super) async fn monitor<T>(
        self,
        health: &SharedHealth,
        states: SocketStates,
        serve: impl Future<Output = T>,
    ) -> T {
        monitor_states(states, |state| Self::observe(health, state), serve).await
    }

    /// The serving loop can see a dropped socket before the SDK callback runs.
    pub(super) fn finished(self, health: &SharedHealth, state: State, planned: bool) {
        if planned || state == State::Connected {
            self.clear(health);
        } else {
            self.failed(health);
        }
    }
}

pub(super) async fn monitor_hub<T>(
    states: watch::Receiver<HubConnectionState>,
    check_client: impl Fn() -> Result<(), BusClientError>,
    disconnected: impl Fn(),
    serve: impl Future<Output = T>,
) -> Result<T, BusClientError> {
    // The socket watch cannot report credential refusals while the SDK is
    // reconnecting. Check for an unconfigured hub so the outer loop, not
    // the SDK's outage recovery, controls how often to try again.
    let unconfigured = async {
        let mut checks = tokio::time::interval(Duration::from_secs(1));
        checks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            checks.tick().await;
            if let Err(
                error @ (BusClientError::HubUnavailable(HubUnavailableReason::NotSetUp)
                | BusClientError::HubNotGranted),
            ) = check_client()
            {
                return error;
            }
        }
    };
    let monitored = monitor_states(
        states,
        |state| {
            // Room serving clears the outage only after both delivery directions are ready.
            if matches!(state, HubConnectionState::Reconnecting { .. }) {
                disconnected();
            }
        },
        serve,
    );
    tokio::select! {
        biased;
        error = unconfigured => Err(error),
        result = monitored => Ok(result),
    }
}

async fn monitor_states<T, S: Copy>(
    mut states: watch::Receiver<S>,
    observe_state: impl Fn(S),
    serve: impl Future<Output = T>,
) -> T {
    let observe = async {
        loop {
            let state = *states.borrow_and_update();
            observe_state(state);
            if states.changed().await.is_err() {
                std::future::pending::<()>().await;
            }
        }
    };
    tokio::select! {
        biased;
        () = observe => unreachable!("connection state watcher does not complete"),
        result = serve => result,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bus::health::{self, RoomHubState};
    use std::cell::Cell;
    use subc_client_rs::HealthReport;
    use tokio::sync::oneshot;

    #[tokio::test]
    async fn room_hub_socket_reconnect_does_not_hide_a_serving_outage() {
        let health: SharedHealth = Default::default();
        let set_state = |state| {
            health
                .lock()
                .unwrap()
                .set_room_hub_state(state, 1, Instant::now())
        };
        let (tx, states) = watch::channel(HubConnectionState::Reconnecting { since_unix_ms: 1 });
        let (_finish, serve) = oneshot::channel::<()>();
        let mut monitored = std::pin::pin!(monitor_hub(
            states,
            || Ok(()),
            || {
                set_state(RoomHubState::Unavailable {
                    reason: "socket disconnected".into(),
                });
            },
            serve
        ));
        let hub_state = || {
            let mut report = HealthReport::ok();
            health::augment(&mut report, &health, 1);
            report.metrics.unwrap()["bus"]["room_hub"]["state"].clone()
        };
        assert!(futures_util::poll!(&mut monitored).is_pending());
        assert_eq!(hub_state(), "unavailable");

        tx.send_replace(HubConnectionState::Connected);
        assert!(futures_util::poll!(&mut monitored).is_pending());
        assert_eq!(
            hub_state(),
            "unavailable",
            "the socket may be up while room serving still fails"
        );
        set_state(RoomHubState::Connected);
        assert_eq!(hub_state(), "connected");
    }

    #[tokio::test(start_paused = true)]
    async fn room_hub_monitor_surfaces_not_set_up_without_a_socket_update() {
        let (_tx, states) = watch::channel(HubConnectionState::Reconnecting { since_unix_ms: 1 });
        let reason = Cell::new(HubUnavailableReason::Unreachable);
        let mut monitored = std::pin::pin!(monitor_hub(
            states,
            || Err(BusClientError::HubUnavailable(reason.get())),
            || {},
            std::future::pending::<()>(),
        ));
        assert!(futures_util::poll!(&mut monitored).is_pending());
        tokio::time::advance(Duration::from_secs(2)).await;
        assert!(futures_util::poll!(&mut monitored).is_pending());

        reason.set(HubUnavailableReason::NotSetUp);
        tokio::time::advance(Duration::from_secs(2)).await;
        assert!(matches!(
            futures_util::poll!(&mut monitored),
            std::task::Poll::Ready(Err(BusClientError::HubUnavailable(
                HubUnavailableReason::NotSetUp
            )))
        ));
    }

    #[tokio::test]
    async fn bus_socket_monitor_tracks_sdk_reconnects_while_serving() {
        let health: SharedHealth = Default::default();
        let (tx, states) = watch::channel(NatsConnectionState::Connected);
        let (finish, serve) = oneshot::channel();
        let mut monitored = std::pin::pin!(ClientSocket.monitor(&health, states, serve));
        let unreachable = || {
            health
                .lock()
                .unwrap()
                .bus_client
                .unreachable_at(Instant::now() + Duration::from_secs(60))
        };
        assert!(futures_util::poll!(&mut monitored).is_pending());
        assert!(!unreachable());

        tx.send_replace(NatsConnectionState::Disconnected);
        assert!(futures_util::poll!(&mut monitored).is_pending());
        assert!(unreachable());
        assert!(!health.lock().unwrap().connected);

        tx.send_replace(NatsConnectionState::Connected);
        assert!(futures_util::poll!(&mut monitored).is_pending());
        assert!(!unreachable());
        assert!(health.lock().unwrap().connected);

        tx.send_replace(NatsConnectionState::Closed);
        assert!(futures_util::poll!(&mut monitored).is_pending());
        assert!(!unreachable());

        finish.send(()).unwrap();
        monitored.await.unwrap();
        ClientSocket.finished(&health, State::Disconnected, true);
        assert!(!unreachable());
    }
}
