use super::*;
use connection_health::monitor_hub;
use cortexkit_bus_client::{
    BusClientOptions, ConnectionState, Error as BusClientError, HubClient, HubUnavailableReason,
};
use cortexkit_claustrum_client::ClaustrumCredentialResolver;
use health::RoomHubState;
use prefrontal_base::bus::room_hub::{
    run_consumer, run_publisher_reporting, NatsRoomHub, RoomHubChanges,
};
use prefrontal_base::subscription_hub::connection::Primary;
use prefrontal_core_store::room_hub::RoomHubPass;
use std::{
    future::Future,
    sync::{
        atomic::{AtomicBool, Ordering},
        Mutex, OnceLock,
    },
};
use subc_client_rs::{ConsumerOptions, SubcConsumer};
use tokio::sync::watch;
use tokio::time::Instant as RetryInstant;

#[derive(Debug)]
enum HubAttemptError {
    NotSetUp,
    Unavailable { state: &'static str, error: String },
    NotGranted,
    Other(String),
}

impl HubAttemptError {
    fn unreachable(error: String) -> Self {
        Self::Unavailable {
            state: "unreachable",
            error,
        }
    }
}

impl From<BusClientError> for HubAttemptError {
    fn from(error: BusClientError) -> Self {
        match error {
            BusClientError::HubUnavailable(HubUnavailableReason::NotSetUp) => Self::NotSetUp,
            BusClientError::HubUnavailable(reason) => Self::Unavailable {
                state: reason.as_str(),
                error: error.to_string(),
            },
            BusClientError::HubNotGranted => Self::NotGranted,
            BusClientError::Bus(_) | BusClientError::Nats(_) => {
                Self::unreachable(error.to_string())
            }
            _ => Self::Other(error.to_string()),
        }
    }
}

async fn run_installed_connections<C, F>(
    store: &AlfonsoCoreStore,
    mut changes: watch::Receiver<u64>,
    reconnecting: impl Fn(),
    installed_hub: impl Fn() -> Option<(String, u64)>,
    client: impl Fn() -> Result<C, HubAttemptError>,
    serve: impl Fn(C) -> F,
) -> Result<(), HubAttemptError>
where
    F: Future<Output = Result<(), HubAttemptError>>,
{
    loop {
        tokio::select! {
            biased;
            changed = changes.changed() => {
                reconnecting();
                if changed.is_err() {
                    return Ok(());
                }
            }
            result = async {
                let current = installed_hub();
                store
                    .hub_room_observe_hub(current.as_ref().map(|(id, generation)| (id.as_str(), *generation)), now_ms())
                    .map_err(|e| HubAttemptError::Other(e.to_string()))?;
                let client = client()?;
                store.hub_room_report_granted(now_ms())
                    .map_err(|e| HubAttemptError::Other(e.to_string()))?;
                serve(client).await
            } => return result,
        }
    }
}

async fn run_attempt(
    link: &HubLink<'_>,
    path: &std::path::Path,
    vault: &ClaustrumCredentialResolver,
    connected_at: &OnceLock<i64>,
) -> Result<(), HubAttemptError> {
    let store = link.store;
    let box_id = store
        .hub_room_box_id(now_ms())
        .map_err(|e| HubAttemptError::Other(e.to_string()))?
        .ok_or_else(|| HubAttemptError::Other("hub room identity unavailable".into()))?;
    let timeout = Duration::from_secs(2);
    let subc = tokio::time::timeout(
        timeout,
        SubcConsumer::connect(path, ConsumerOptions::default()),
    )
    .await
    .map_err(|_| HubAttemptError::unreachable("ckbus route connect timeout".to_owned()))?
    .map_err(|e| HubAttemptError::unreachable(e.to_string()))?;
    let mut opts = BusClientOptions::new(CORE_MODULE_ID)?;
    opts.request_timeout = timeout;
    let connection = HubClient::connect(Arc::new(subc), opts).await?;
    if connection.box_id().as_ref().map(|id| id.as_str()) != Some(box_id.as_str()) {
        return Err(HubAttemptError::Other(
            "ckbus hub credential scope mismatch".into(),
        ));
    }
    let deliver = format!("ckdel.{box_id}.{CORE_MODULE_ID}.rooms");
    let state = connection.connection_state();
    let serve = run_installed_connections(
        store,
        connection.connection_changes(),
        || link.unavailable("unreachable", "waiting for the room publisher and consumer"),
        || {
            connection
                .hub()
                .map(|hub| (hub.id().to_owned(), hub.generation()))
        },
        || connection.client().map_err(Into::into),
        |client| async {
            let hub = NatsRoomHub::connect(client)
                .await
                .map_err(HubAttemptError::unreachable)?;
            connected_at.get_or_init(now_ms);
            let receiving = AtomicBool::new(false);
            let publishing = AtomicBool::new(false);
            // Login alone does not mean room delivery is usable. A post needs
            // both the publisher and the consumer that receives the hub echo.
            let mark_ready = || {
                if receiving.load(Ordering::Relaxed)
                    && publishing.load(Ordering::Relaxed)
                    && matches!(*state.borrow(), ConnectionState::Connected)
                {
                    link.connected();
                }
            };
            let inbox_ready = || {
                receiving.store(true, Ordering::Relaxed);
                mark_ready();
            };
            let publisher_ready = || {
                publishing.store(true, Ordering::Relaxed);
                mark_ready();
            };
            let sessions =
                crate::entorhinal_sessions::SubcSessionService::new(path, Default::default());
            tokio::select! {
                result = run_consumer(store, &hub, vault, &box_id, &deliver, &sessions, inbox_ready) => result.map_err(HubAttemptError::Other),
                result = run_publisher_reporting(store, &hub, vault, publisher_ready) => result.map_err(HubAttemptError::Other),
            }
        },
    );
    let result = monitor_hub(
        state.clone(),
        || connection.client().map(drop),
        || link.failed("unreachable", "hub socket disconnected"),
        serve,
    )
    .await?;
    connection.client()?;
    result
}

async fn run_while_primary_ready<F>(
    mut primary: Primary,
    disconnected: impl Fn(),
    serve: impl Fn() -> F,
) where
    F: Future<Output = ()>,
{
    while let Some(closed) = primary.ready().await {
        tokio::select! {
            biased;
            () = closed => disconnected(),
            () = serve() => return,
        }
    }
}

pub(super) async fn run(store: Arc<AlfonsoCoreStore>, path: PathBuf, health: health::SharedHealth) {
    let link = HubLink::new(&store, &health);
    link.unavailable("unreachable", "waiting for the ckbus primary connection");
    let disconnected = || link.failed("unreachable", "ckbus primary connection closed");
    run_while_primary_ready(Primary::for_path(&path), disconnected, || {
        run_generation(&link, &path)
    })
    .await;
}

async fn run_generation(link: &HubLink<'_>, path: &std::path::Path) {
    let vault = ClaustrumCredentialResolver::new(path.to_path_buf(), CORE_MODULE_ID);
    retry_hub(link, || async {
        let connected_at = OnceLock::new();
        let result = run_attempt(link, path, &vault, &connected_at).await;
        (result, connected_at.get().copied())
    })
    .await;
}

const UNCONFIGURED_HUB_RETRY: Duration = Duration::from_secs(60);
const OUTAGE_LOG_INTERVAL: Duration = Duration::from_secs(10 * 60);

struct HubOutage {
    started: RetryInstant,
    last_logged: RetryInstant,
    failures: u64,
}

#[derive(Default)]
struct HubOutageLog(Option<HubOutage>);

impl HubOutageLog {
    fn failed(&mut self, now: RetryInstant) -> Option<(u64, Duration)> {
        let outage = self.0.get_or_insert(HubOutage {
            started: now,
            last_logged: now,
            failures: 0,
        });
        outage.failures = outage.failures.saturating_add(1);
        if outage.failures == 1 || now.duration_since(outage.last_logged) >= OUTAGE_LOG_INTERVAL {
            outage.last_logged = now;
            Some((outage.failures, now.duration_since(outage.started)))
        } else {
            None
        }
    }

    fn connected(&mut self, now: RetryInstant) -> Option<(u64, Duration)> {
        self.0
            .take()
            .map(|outage| (outage.failures, now.duration_since(outage.started)))
    }
}

struct HubLink<'a> {
    store: &'a AlfonsoCoreStore,
    health: &'a health::SharedHealth,
    outage: Mutex<HubOutageLog>,
}

impl<'a> HubLink<'a> {
    fn new(store: &'a AlfonsoCoreStore, health: &'a health::SharedHealth) -> Self {
        Self {
            store,
            health,
            outage: Mutex::default(),
        }
    }

    fn set_state(&self, state: RoomHubState, app_state: Option<&str>) {
        self.health
            .lock()
            .unwrap()
            .set_room_hub_state(state, now_ms(), std::time::Instant::now());
        self.store
            .set_room_hub_unavailable(app_state.map(str::to_owned));
    }

    fn unavailable(&self, app_reason: &str, error: &str) {
        self.set_state(
            RoomHubState::Unavailable {
                reason: error.into(),
            },
            Some(app_reason),
        );
    }

    fn failed(&self, app_reason: &str, error: &str) {
        self.unavailable(app_reason, error);
        match self.outage.lock().unwrap().failed(RetryInstant::now()) {
            Some((1, _)) => {
                tracing::warn!(%error, "shared rooms: the hub connection failed; retrying with backoff")
            }
            Some((failures, elapsed)) => {
                tracing::warn!(%error, failures, outage_seconds = elapsed.as_secs(), "shared rooms: the hub connection is still down")
            }
            None => {}
        }
    }

    fn connected(&self) {
        self.set_state(RoomHubState::Connected, None);
        if let Some((failures, elapsed)) =
            self.outage.lock().unwrap().connected(RetryInstant::now())
        {
            tracing::info!(
                failures,
                outage_seconds = elapsed.as_secs(),
                "shared rooms: the hub connection recovered"
            );
        }
    }
}

async fn retry_hub<F>(link: &HubLink<'_>, mut attempt: impl FnMut() -> F)
where
    F: Future<Output = (Result<(), HubAttemptError>, Option<i64>)>,
{
    let mut backoff = ReconnectBackoff::new();
    loop {
        let (result, connected_at) = attempt().await;
        match result {
            Err(HubAttemptError::NotSetUp) => {
                link.set_state(RoomHubState::NotSetUp, Some("not_set_up"));
                backoff = ReconnectBackoff::new();
                tokio::time::sleep(UNCONFIGURED_HUB_RETRY).await;
                continue;
            }
            Err(HubAttemptError::Unavailable { state, error }) => {
                link.failed(state, &error);
            }
            Err(HubAttemptError::NotGranted) => {
                link.set_state(RoomHubState::NotGranted, None);
                // Poll slowly for a grant. A failed notice write uses the normal backoff.
                if link.store.hub_room_report_not_granted(now_ms()).is_ok() {
                    backoff = ReconnectBackoff::new();
                    tokio::time::sleep(UNCONFIGURED_HUB_RETRY).await;
                    continue;
                }
            }
            Err(HubAttemptError::Other(error)) => {
                link.failed("unreachable", &error);
            }
            Ok(()) => {
                link.failed("unreachable", "room hub serving stopped");
            }
        }
        let served_ms = connected_at.map(|at| now_ms().saturating_sub(at));
        tokio::time::sleep(backoff.after_attempt(served_ms, now_ms().unsigned_abs() % 101)).await;
    }
}

/// The real-daemon e2e rig's stand-in for the shared rooms hub. Debug core on
/// the loopback test bus (see `test_bus` in the parent module) runs without
/// ck-bus, which issues the hub connection credential, and without the vault
/// module that seals room records (`ClaustrumCredentialResolver`), so `run`
/// above would never report the hub as serving and every room create would be
/// refused. Here the production publisher and consumer run against the test
/// server's HUB_ROOMS stream instead and seal records with `ScratchSeal`, a
/// fixed-key stand-in for the vault. Compiled out of release builds, like the
/// test bus itself.
#[cfg(debug_assertions)]
pub(super) mod test_bus_hub {
    use super::*;
    use crate::scratch_seal::ScratchSeal;

    pub(in crate::bus) async fn run(
        store: Arc<AlfonsoCoreStore>,
        url: String,
        path: PathBuf,
        health: health::SharedHealth,
    ) {
        let link = HubLink::new(&store, &health);
        link.unavailable("unreachable", "waiting for the test bus room hub");
        retry_hub(&link, || async {
            let connected_at = OnceLock::new();
            let result = attempt(&link, &url, &path, &connected_at).await;
            (result, connected_at.get().copied())
        })
        .await;
    }

    async fn attempt(
        link: &HubLink<'_>,
        url: &str,
        path: &std::path::Path,
        connected_at: &OnceLock<i64>,
    ) -> Result<(), HubAttemptError> {
        let store = link.store;
        let box_id = store
            .hub_room_box_id(now_ms())
            .map_err(|e| HubAttemptError::Other(e.to_string()))?
            .ok_or_else(|| HubAttemptError::Other("hub room identity unavailable".into()))?;
        let client = async_nats::connect(url)
            .await
            .map_err(|e| HubAttemptError::unreachable(e.to_string()))?;
        let hub = NatsRoomHub::connect(client)
            .await
            .map_err(HubAttemptError::unreachable)?;
        connected_at.get_or_init(now_ms);
        let deliver = format!("ckdel.{box_id}.{CORE_MODULE_ID}.rooms");
        // As on the production link, the hub counts as serving only once both
        // the publisher and the consumer that receives the hub echo are up.
        let receiving = AtomicBool::new(false);
        let publishing = AtomicBool::new(false);
        let mark_ready = || {
            if receiving.load(Ordering::Relaxed) && publishing.load(Ordering::Relaxed) {
                link.connected();
            }
        };
        let inbox_ready = || {
            receiving.store(true, Ordering::Relaxed);
            mark_ready();
        };
        let publisher_ready = || {
            publishing.store(true, Ordering::Relaxed);
            mark_ready();
        };
        let sessions =
            crate::entorhinal_sessions::SubcSessionService::new(path, Default::default());
        tokio::select! {
            result = run_consumer(store, &hub, &ScratchSeal, &box_id, &deliver, &sessions, inbox_ready) => result.map_err(HubAttemptError::Other),
            result = run_publisher_reporting(store, &hub, &ScratchSeal, publisher_ready) => result.map_err(HubAttemptError::Other),
        }
    }
}

pub(super) async fn recover_pushes(
    store: Arc<AlfonsoCoreStore>,
    manager: Arc<crate::manager_runtime::ManagerRuntime>,
) {
    let changes = RoomHubChanges::new(&store, RoomHubPass::PushRecovery);
    loop {
        changes.begin_pass();
        match dispatch_hub_pushes(&store, &manager, now_ms()).await {
            Ok(false) => {
                changes
                    .wait_until(Instant::now() + RoomHubChanges::BACKSTOP)
                    .await;
                continue;
            }
            Ok(true) => {}
            Err(error) => {
                tracing::warn!(%error, "shared rooms: resending phone pushes for hub posts failed; retrying on the next pass");
            }
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

/// Send the queued room-mention pushes: every local room's, and those of the
/// shared-room posts that this computer has to alert about. The store queues them in the transaction
/// that commits the post, so this is the only place a mention push starts.
/// `recover_pushes` runs this whenever a commit writes the queue, and on a
/// backstop timer.
pub async fn dispatch_hub_pushes(
    store: &AlfonsoCoreStore,
    manager: &crate::manager_runtime::ManagerRuntime,
    now: i64,
) -> Result<bool, prefrontal_core_store::CoreStoreError> {
    let intents = store.hub_room_push_intents_due(32, now)?;
    let found_work = !intents.is_empty();
    for (room_id, seq, payload, expires_at) in intents {
        if now >= expires_at {
            store.hub_room_finish_push(&room_id, seq)?;
            continue;
        }
        let names = payload["personNames"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|value| value.as_str().map(str::to_owned))
            .collect::<Vec<_>>();
        let mut retry = false;
        for mention in crate::room_mention::room_mention_pushes_with_person_names(&payload, &names)
        {
            // The person read the room through this post on the phone or the
            // desktop before the push went out: a banner would only repeat it.
            // A failed read sends the push: a missed mention costs more than a
            // repeated one.
            if store
                .room_person_read_seq(&mention.room_id)
                .is_ok_and(|read| read >= mention.post_seq)
            {
                crate::push_sender::log_room_mention_issue_once(
                    &mention.room_id,
                    &mention.post_seq.to_string(),
                    "already_read",
                    |line| eprintln!("{line}"),
                );
                continue;
            }
            // An invitation to speak that came too late would send the person into a
            // meeting that moved on. After a failed read it goes out, as above.
            if mention.reason == Some("floor")
                && store
                    .room_floor_invitation_is_over(&mention.room_id, mention.post_seq)
                    .unwrap_or(false)
            {
                continue;
            }
            retry |= !manager.push_room_mention(&mention, now).await;
        }
        if retry {
            store.hub_room_retry_push(&room_id, seq, now)?;
        } else {
            store.hub_room_finish_push(&room_id, seq)?;
        }
    }
    Ok(found_work)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn room_hub_outage_logs_the_first_failure_periodic_summaries_and_one_recovery() {
        let mut log = HubOutageLog::default();
        let start = RetryInstant::now();
        let at = |seconds| start + Duration::from_secs(seconds);

        assert_eq!(
            log.connected(at(0)),
            None,
            "no recovery line on a healthy start"
        );
        assert_eq!(log.failed(at(1)), Some((1, Duration::ZERO)));
        assert_eq!(log.failed(at(2)), None);
        assert_eq!(log.failed(at(600)), None);
        assert_eq!(log.failed(at(601)), Some((4, Duration::from_secs(600))));
        assert_eq!(log.failed(at(1200)), None);
        assert_eq!(log.failed(at(1205)), Some((6, Duration::from_secs(1204))));
        assert_eq!(
            log.connected(at(1206)),
            Some((6, Duration::from_secs(1205)))
        );
        assert_eq!(log.connected(at(1207)), None);
        assert_eq!(
            log.failed(at(1208)),
            Some((1, Duration::ZERO)),
            "new outage"
        );
    }

    #[tokio::test]
    async fn room_hub_starts_only_while_its_primary_generation_is_ready() {
        use prefrontal_base::subscription_hub::connection::{closed, Registration};
        use std::cell::Cell;
        use std::future::pending;
        use tokio::sync::oneshot;

        let path = PathBuf::from("room-hub-primary-generation-test");
        let registration = Registration::new(path.clone());
        let starts = Cell::new(0);
        let disconnects = Cell::new(0);
        let (retire, retiring) = oneshot::channel();
        let mut run = std::pin::pin!(run_while_primary_ready(
            Primary::for_path(&path),
            || disconnects.set(disconnects.get() + 1),
            || async {
                starts.set(starts.get() + 1);
                pending().await
            }
        ));

        assert!(futures_util::poll!(&mut run).is_pending());
        assert_eq!(starts.get(), 0);
        registration.ready(
            0,
            closed(async {
                let _ = retiring.await;
            }),
        );
        assert!(futures_util::poll!(&mut run).is_pending());
        assert_eq!(starts.get(), 1);
        assert_eq!(disconnects.get(), 0);
        retire.send(()).unwrap();
        assert!(futures_util::poll!(&mut run).is_pending());
        assert_eq!(starts.get(), 1);
        assert_eq!(disconnects.get(), 1);
        registration.ready(1, closed(pending()));
        assert!(futures_util::poll!(&mut run).is_pending());
        assert_eq!(starts.get(), 2);
    }
    use prefrontal_core::rooms::{CreateRoomInput, RoomIdentity, RoomKind};
    use std::{cell::Cell, future::pending, time::Instant};
    use subc_client_rs::{HealthReport, HealthStatus};

    const OLD: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const NEW: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

    #[test]
    fn room_hub_state_comes_from_typed_credential_refusal() {
        assert!(matches!(
            HubAttemptError::from(BusClientError::HubUnavailable(
                HubUnavailableReason::NotSetUp
            )),
            HubAttemptError::NotSetUp
        ));
        for (reason, expected) in [
            (HubUnavailableReason::Unreachable, "unreachable"),
            (HubUnavailableReason::Moving, "moving"),
        ] {
            assert!(matches!(
                HubAttemptError::from(BusClientError::HubUnavailable(reason)),
                HubAttemptError::Unavailable { state, .. } if state == expected
            ));
        }
        assert!(matches!(
            HubAttemptError::from(BusClientError::HubNotGranted),
            HubAttemptError::NotGranted
        ));
    }

    fn retry_store(dir: &prefrontal_test_support::ScratchDir) -> AlfonsoCoreStore {
        prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
            "room-hub-retry",
            dir.path().join("core.sqlite").to_string_lossy(),
        ))
        .unwrap()
    }

    fn health_report(health: &health::SharedHealth) -> HealthReport {
        let mut report = HealthReport::ok();
        health::augment(&mut report, health, now_ms());
        report
    }

    fn start_room_hub_outage_past_grace(health: &health::SharedHealth) {
        health.lock().unwrap().set_room_hub_state(
            RoomHubState::Unavailable {
                reason: "earlier failure".into(),
            },
            1,
            Instant::now() - Duration::from_millis(health::ROOM_CONSUMER_GRACE_MS as u64 + 1),
        );
    }

    #[tokio::test(start_paused = true)]
    async fn room_hub_not_set_up_is_healthy_and_retries_until_a_hub_appears() {
        let dir = prefrontal_test_support::ScratchDir::new("room-hub-unconfigured");
        let store = retry_store(&dir);
        let health: health::SharedHealth = Default::default();
        // A previously recorded failure must stop counting once the daemon confirms there is no hub.
        start_room_hub_outage_past_grace(&health);
        assert_eq!(health_report(&health).status, HealthStatus::Degraded);
        let attempts = Cell::new(0);
        let configured = Cell::new(false);
        let link = HubLink::new(&store, &health);
        let mut running = std::pin::pin!(retry_hub(&link, || async {
            attempts.set(attempts.get() + 1);
            if configured.get() {
                link.connected();
                pending().await
            } else {
                (
                    Err(BusClientError::HubUnavailable(HubUnavailableReason::NotSetUp).into()),
                    None,
                )
            }
        }));

        for expected_attempts in 1..=6 {
            assert!(futures_util::poll!(&mut running).is_pending());
            assert_eq!(attempts.get(), expected_attempts);
            let report = health_report(&health);
            assert_eq!(report.status, HealthStatus::Ok);
            assert!(report.detail.is_none());
            let hub = &report.metrics.unwrap()["bus"]["room_hub"];
            let since_ms = hub["since_ms"].as_i64().unwrap();
            assert_ne!(since_ms, 1, "not having a hub is not part of the outage");
            assert_eq!(*hub, json!({"state":"not_set_up", "since_ms":since_ms}));
            tokio::time::advance(Duration::from_secs(59)).await;
            assert!(futures_util::poll!(&mut running).is_pending());
            assert_eq!(attempts.get(), expected_attempts);
            tokio::time::advance(Duration::from_secs(1)).await;
        }

        configured.set(true);
        assert!(futures_util::poll!(&mut running).is_pending());
        assert_eq!(attempts.get(), 7);
        let report = health_report(&health);
        assert_eq!(report.status, HealthStatus::Ok);
        let hub = &report.metrics.unwrap()["bus"]["room_hub"];
        assert_eq!(
            *hub,
            json!({"state":"connected", "since_ms":hub["since_ms"].as_i64().unwrap()})
        );
    }

    #[tokio::test(start_paused = true)]
    async fn room_hub_retries_a_missing_grant_and_resolves_the_alert_on_authenticated_connect() {
        let dir = prefrontal_test_support::ScratchDir::new("room-hub-grant");
        let store = retry_store(&dir);
        let health: health::SharedHealth = Default::default();
        let attempts = Cell::new(0);
        let granted = Cell::new(false);
        let (notify, changes) = watch::channel(0);
        let link = HubLink::new(&store, &health);
        let mut running = std::pin::pin!(retry_hub(&link, || async {
            attempts.set(attempts.get() + 1);
            let result = run_installed_connections(
                &store,
                changes.clone(),
                || {},
                || None,
                || {
                    granted
                        .get()
                        .then_some(())
                        .ok_or(HubAttemptError::NotGranted)
                },
                |()| {
                    link.connected();
                    pending()
                },
            )
            .await;
            (result, None)
        }));
        let alert = |episode: &str| {
            store
                .get_user_notice_by_key(
                    "module",
                    "prefrontal",
                    &format!("room_hub:0::15:hub_not_granted:1:{episode}"),
                )
                .unwrap()
        };

        assert!(futures_util::poll!(&mut running).is_pending());
        assert_eq!(attempts.get(), 1);
        assert_eq!(alert("1").unwrap().resolved_at, None);
        assert_eq!(
            health_report(&health).metrics.unwrap()["bus"]["room_hub"]["state"],
            "not_granted"
        );
        tokio::time::advance(Duration::from_secs(59)).await;
        assert!(futures_util::poll!(&mut running).is_pending());
        assert_eq!(attempts.get(), 1);
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(futures_util::poll!(&mut running).is_pending());
        assert_eq!(attempts.get(), 2);
        assert_eq!(alert("1").unwrap().resolved_at, None);
        assert!(alert("2").is_none());

        granted.set(true);
        tokio::time::advance(Duration::from_secs(60)).await;
        assert!(futures_util::poll!(&mut running).is_pending());
        assert_eq!(attempts.get(), 3);
        assert_eq!(alert("1").unwrap().state, "resolved");
        assert_eq!(
            health_report(&health).metrics.unwrap()["bus"]["room_hub"]["state"],
            "connected"
        );

        granted.set(false);
        notify.send(1).unwrap();
        assert!(futures_util::poll!(&mut running).is_pending());
        assert_eq!(alert("2").unwrap().resolved_at, None);
        assert!(alert("1").unwrap().resolved_at.is_some());
    }

    #[tokio::test(start_paused = true)]
    async fn room_hub_real_failures_keep_the_outage_past_the_room_grace() {
        let dir = prefrontal_test_support::ScratchDir::new("room-hub-outages");
        let store = retry_store(&dir);
        for client_error in [
            BusClientError::HubUnavailable(HubUnavailableReason::Unreachable),
            BusClientError::HubUnavailable(HubUnavailableReason::Moving),
            BusClientError::RouteRefused {
                code: "unknown_module".into(),
                expected_back: Some(false),
            },
            BusClientError::Refused("not_set_up".into()),
        ] {
            let health: health::SharedHealth = Default::default();
            start_room_hub_outage_past_grace(&health);
            let mut client_error = Some(client_error);
            let link = HubLink::new(&store, &health);
            let mut running = std::pin::pin!(retry_hub(&link, || {
                std::future::ready((Err(client_error.take().unwrap().into()), None))
            }));
            assert!(futures_util::poll!(&mut running).is_pending());
            let report = health_report(&health);
            assert_eq!(report.status, HealthStatus::Degraded);
            assert!(report.detail.unwrap().contains("room_hub: down"));
            let hub = &report.metrics.unwrap()["bus"]["room_hub"];
            assert_eq!(hub["state"], "unavailable");
            assert_eq!(hub["since_ms"], 1, "retrying does not restart the outage");
            assert_ne!(hub["reason"], "earlier failure");
        }
    }

    #[tokio::test]
    async fn hub_publisher_failure_marks_the_app_link_unreachable() {
        let dir = prefrontal_test_support::ScratchDir::new("room-hub-publisher-outage");
        let store = retry_store(&dir);
        let health: health::SharedHealth = Default::default();
        assert_eq!(store.room_hub_unavailable(), None);

        // The socket connected, but the publisher failed and is in backoff.
        let link = HubLink::new(&store, &health);
        let mut running = std::pin::pin!(retry_hub(&link, || async {
            (
                Err(HubAttemptError::Other("publisher stopped".into())),
                Some(now_ms()),
            )
        }));
        assert!(futures_util::poll!(&mut running).is_pending());
        assert_eq!(
            store.room_hub_unavailable().as_deref(),
            Some("unreachable"),
            "an absent link state tells the app that the hub is healthy"
        );
        let detail = &health_report(&health).metrics.unwrap()["bus"]["room_hub"];
        assert_eq!(detail["state"], "unavailable");
        assert_eq!(detail["reason"], "publisher stopped");
    }

    #[tokio::test]
    async fn only_a_connection_change_to_a_new_hub_id_starts_a_reseed() {
        let dir = prefrontal_test_support::ScratchDir::new("room-hub-connection-change");
        let path = dir.path().join("store.db");
        let store =
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                "room-hub-connection-change",
                path.to_string_lossy(),
            ))
            .unwrap();
        let chair = RoomIdentity::new("opencode", "hub-move-chair");
        let mut room = CreateRoomInput::meeting("Before the hub move", vec![]);
        room.room_id = Some("rm_connection_change".into());
        room.mode = RoomKind::Channel;
        store.create_room_with_events(&chair, &room).unwrap();
        let sql = rusqlite::Connection::open(&path).unwrap();
        assert_eq!(
            sql.execute(
                "UPDATE rooms SET hub_mode='hub' WHERE room_id='rm_connection_change'",
                []
            )
            .unwrap(),
            1
        );

        let hub_ids = || {
            sql.query_row(
                "SELECT seeded_hub_id,reseeding_hub_id FROM room_hub_store",
                [],
                |row| {
                    Ok((
                        row.get::<_, Option<String>>(0)?,
                        row.get::<_, Option<String>>(1)?,
                    ))
                },
            )
            .unwrap()
        };
        let (notify, changes) = watch::channel(0);
        let installed = Cell::new(Some((OLD, 1)));
        let mut running = std::pin::pin!(run_installed_connections(
            &store,
            changes,
            || {},
            || installed
                .get()
                .map(|(id, generation)| (id.to_owned(), generation)),
            || Ok(()),
            |()| pending(),
        ));
        assert!(futures_util::poll!(running.as_mut()).is_pending());
        assert_eq!(hub_ids(), (Some(OLD.into()), None));
        assert_eq!(store.hub_room_reseed_remaining().unwrap(), 0);

        installed.set(Some((NEW, 2)));
        assert!(futures_util::poll!(running.as_mut()).is_pending());
        assert_eq!(store.hub_room_reseed_remaining().unwrap(), 0);

        notify.send(1).unwrap();
        assert!(futures_util::poll!(running.as_mut()).is_pending());
        assert_eq!(hub_ids(), (Some(OLD.into()), Some(NEW.into())));
        assert_eq!(store.hub_room_reseed_remaining().unwrap(), 1);
        assert_eq!(store.hub_room_checkpoint().unwrap(), 0);

        // A second reseed would reset progress against the new hub.
        sql.execute("UPDATE room_hub_store SET received_through=42", [])
            .unwrap();
        for (revision, current) in [(2, Some((NEW, 3))), (3, None)] {
            installed.set(current);
            notify.send(revision).unwrap();
            assert!(futures_util::poll!(running.as_mut()).is_pending());
            assert_eq!(hub_ids(), (Some(OLD.into()), Some(NEW.into())));
            assert_eq!(store.hub_room_reseed_remaining().unwrap(), 1);
            assert_eq!(store.hub_room_checkpoint().unwrap(), 42);
        }
    }
}
