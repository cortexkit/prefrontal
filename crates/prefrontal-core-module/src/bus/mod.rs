//! Core's authenticated NATS connection for announcing deliveries on behalf of agents.
//! Room events are announced through the outbox and consumed back by core's ROOM
//! durable; wake fires are consumed through each agent's WAKE durable.
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
pub(crate) mod ability_access_events;
mod access_hints;
#[cfg(feature = "test-support")]
#[doc(hidden)]
pub use ability_access_events::watch as watch_ability_access_hints_for_tests;
mod agent_durables;
pub use prefrontal_base::bus::broca_run_events;
mod connection_health;
use prefrontal_base::bus::delivery_retry;
pub use prefrontal_base::bus::entorhinal_changes;
pub use prefrontal_base::bus::event_cursor;
pub use prefrontal_base::bus::event_readers;
use prefrontal_base::bus::handoff;
pub use prefrontal_base::bus::health;
pub use prefrontal_base::bus::module_events;
mod outbox_pass;
pub mod peer_consumer;
pub use prefrontal_base::bus::publisher;
mod preference_hints;
mod room_board_proposals;
pub mod room_consumer;
mod room_hub;
pub(crate) use prefrontal_base::bus::session_liveness;
use prefrontal_base::bus::subject_filter;
mod store_health;
pub(crate) use prefrontal_base::bus::time;
pub use prefrontal_base::bus::tokens;
// Public, but hidden, so the binary's tests can drain the room-mention queue.
#[doc(hidden)]
pub use room_hub::dispatch_hub_pushes;
pub mod wake_consumer;
use self::time::now_ms;
use crate::manager_runtime::ManagerRuntime;
use base64::{engine::general_purpose::STANDARD, Engine};
use connection_health::ClientSocket;
use cortexkit_bus_naming::{shipped_streams, validate_store_retention, AccountNames};
use cortexkit_bus_nats::{ConnectConfig, NatsConnection, NatsStreamCursor};
use cortexkit_bus_trait::{BusError, DurableOwner, Stream};
use prefrontal_core_store::AlfonsoCoreStore;
use serde::Deserialize;
use serde_json::{json, Value};
use std::{collections::HashSet, path::PathBuf, sync::Arc, time::Duration};
use subc_client_rs::{CallOptions, ConsumerOptions, SubcConsumer};
use subc_protocol::{BindIdentity, RouteTarget};
use tokio::time::Instant;

/// The module id core's credential is issued to; it also names core's one
/// durable on the ROOM stream (`m_prefrontal`, built by the naming crate).
use prefrontal_core::MODULE_ID as CORE_MODULE_ID;

const MAINTENANCE_INTERVAL: Duration = Duration::from_secs(30);
const OUTBOX_PRUNE_INTERVAL: Duration = Duration::from_secs(60 * 60);

#[derive(Default)]
struct MaintenanceCadence {
    next: Option<Instant>,
}

impl MaintenanceCadence {
    fn due(&mut self, now: Instant, interval: Duration) -> bool {
        if self.next.is_some_and(|next| now < next) {
            return false;
        }
        self.next = Some(now + interval);
        true
    }
}

/// Shared across reconnects and health refreshes so traffic cannot multiply maintenance.
#[derive(Default)]
pub(crate) struct Maintenance {
    prune: MaintenanceCadence,
    expiry: MaintenanceCadence,
}

impl Maintenance {
    pub(crate) fn reserve_expiry_sweep(&mut self, now: Instant) -> bool {
        self.expiry.due(now, MAINTENANCE_INTERVAL)
    }
}

async fn prune_outbox(
    maintenance: &std::sync::Mutex<Maintenance>,
    store: Arc<AlfonsoCoreStore>,
    now: Instant,
    timestamp_ms: i64,
) -> Result<Option<Result<usize, String>>, String> {
    if !maintenance
        .lock()
        .unwrap()
        .prune
        .due(now, OUTBOX_PRUNE_INTERVAL)
    {
        return Ok(None);
    }
    tokio::task::spawn_blocking(move || {
        let pruned = store
            .bus_prune(timestamp_ms)
            .map_err(|error| error.to_string())?;
        store
            .prune_board_receipts(timestamp_ms)
            .map_err(|error| error.message)?;
        Ok(pruned)
    })
    .await
    .map(Some)
    .map_err(|error| error.to_string())
}
#[derive(Clone, Debug, Deserialize)]
pub struct Credential {
    pub jwt: String,
    pub exp: i64,
    pub acct: String,
    pub account_public: String,
    pub inbox_prefix: String,
    pub server_url: String,
    pub credential_public: String,
    pub user_jwt_id: String,
    pub spawn_generation: u64,
    pub credential_epoch: u64,
}
#[derive(Debug, Deserialize)]
struct Renewal {
    jwt: String,
    exp: i64,
    credential_public: String,
    user_jwt_id: String,
    spawn_generation: u64,
    credential_epoch: u64,
}
impl Credential {
    fn validate(&self) -> Result<(), String> {
        AccountNames::derive(&self.acct).map_err(|e| e.to_string())?;
        let config = ConnectConfig::new(&self.credential_public).map_err(|e| e.to_string())?;
        if config.inbox_prefix() != self.inbox_prefix {
            return Err("ckbus inbox prefix mismatch".into());
        }
        // Without TLS, sending the JWT to a remote address could disclose it.
        // Only the loopback listener is trusted for this local connection.
        let suffix = self
            .server_url
            .strip_prefix("nats://127.0.0.1:")
            .ok_or("ckbus server must be nats://127.0.0.1:<port>")?;
        let port = suffix
            .parse::<u16>()
            .map_err(|_| "invalid ckbus server port")?;
        if port == 0 || self.exp <= now_ms() / 1000 {
            return Err("expired credential or invalid server port".into());
        }
        Ok(())
    }
    fn apply(&mut self, renew: Renewal) -> Result<(), String> {
        if renew.credential_public != self.credential_public
            || renew.spawn_generation != self.spawn_generation
            || renew.credential_epoch != self.credential_epoch
            || renew.exp <= self.exp
        {
            return Err("ckbus renewal identity or expiry mismatch".into());
        }
        self.jwt = renew.jwt;
        self.exp = renew.exp;
        self.user_jwt_id = renew.user_jwt_id;
        Ok(())
    }
}
/// Require each owning store's declared retention to cover its stream's maximum age.
/// This validation does not start a consumer.
pub fn check_retention(acct: &str, wake_days: u64) -> Result<(), String> {
    let names = AccountNames::derive(acct).map_err(|e| e.to_string())?;
    for stream in shipped_streams(&names) {
        let retention = if stream.name.ends_with("_ROOM") {
            Duration::from_secs(7 * 86400)
        } else if stream.name.ends_with("_WAKE") {
            Duration::from_secs(wake_days.saturating_mul(86400))
        } else if stream.name.ends_with("_PEER") {
            // Federation retains the custody record independently of the local
            // peer queue's 48-hour delivery deadline.
            Duration::from_millis(prefrontal_core_store::fed_handoff::RETENTION_MS as u64)
        } else {
            continue;
        };
        validate_store_retention(&stream, retention).map_err(|e| e.to_string())?;
    }
    Ok(())
}
pub struct BusClient {
    pub connection: NatsConnection,
    pub account: AccountNames,
}
impl BusClient {
    pub fn local_box_id(&self) -> Option<&str> {
        self.account
            .account()
            .strip_prefix("box_")
            .filter(|id| prefrontal_core_store::fed_handoff::valid_box(id))
    }

    /// Read the existing durable consumer's info; only ck-bus may create workload durables.
    pub async fn bind(
        &self,
        stream: &str,
        owner: DurableOwner<'_>,
    ) -> Result<NatsStreamCursor, String> {
        if let DurableOwner::Agent(id) = owner {
            tokens::validate_agent(id)?;
        }
        tokio::time::timeout(
            Duration::from_secs(2),
            self.connection.stream(stream).consumer(owner),
        )
        .await
        .map_err(|_| "bus bind timeout".to_owned())?
        .map_err(|e| e.to_string())
    }
}
struct CredentialRoute {
    consumer: SubcConsumer,
    identity: BindIdentity,
}

impl CredentialRoute {
    async fn connect(path: PathBuf) -> Result<Self, String> {
        let consumer = tokio::time::timeout(
            Duration::from_secs(2),
            SubcConsumer::connect(&path, ConsumerOptions::default()),
        )
        .await
        .map_err(|_| "ckbus route connect timeout".to_owned())?
        .map_err(|e| e.to_string())?;
        Ok(Self {
            consumer,
            identity: BindIdentity::new(prefrontal_core::MODULE_ID, "bus"),
        })
    }
    async fn call(&self, method: &str, params: Value) -> Result<Value, String> {
        let body = serde_json::to_vec(&json!({"method":method,"params":params}))
            .map_err(|e| e.to_string())?;
        let reply = prefrontal_base::route_open::call(
            &self.consumer,
            RouteTarget::ManagementSurface {
                module_id: "ckbus".into(),
            },
            self.identity.clone(),
            body,
            CallOptions {
                timeout: Duration::from_secs(2),
                ..Default::default()
            },
        )
        .await
        .map_err(|e| e.to_string())?;
        let value: Value = serde_json::from_slice(&reply).map_err(|e| e.to_string())?;
        value
            .get("result")
            .cloned()
            .ok_or_else(|| format!("ckbus reply lacks result: {value}"))
    }
    async fn sign(&self, key: &str, nonce: &[u8]) -> Result<Vec<u8>, String> {
        let value = self
            .call(
                "ckbus.nonce_sign",
                json!({"credential_public":key,"nonce_b64":STANDARD.encode(nonce)}),
            )
            .await?;
        let bytes = STANDARD
            .decode(
                value["signature_b64"]
                    .as_str()
                    .ok_or("ckbus signature absent")?,
            )
            .map_err(|e| e.to_string())?;
        if bytes.len() != 64 {
            return Err("ckbus signature must be 64 bytes".into());
        }
        Ok(bytes)
    }
}
/// The ck-bus calls that issue and renew core's login. Production sends them
/// over the credential route; tests substitute a scripted ck-bus. The future is
/// declared `Send` because the bus loop runs on a spawned task.
trait LoginRoute {
    fn call(
        &self,
        method: &str,
        params: Value,
    ) -> impl std::future::Future<Output = Result<Value, String>> + Send;
}
impl LoginRoute for CredentialRoute {
    fn call(
        &self,
        method: &str,
        params: Value,
    ) -> impl std::future::Future<Output = Result<Value, String>> + Send {
        CredentialRoute::call(self, method, params)
    }
}

/// Request a new bus login for core with `ckbus.credential`.
///
/// Every `ckbus.credential` call mints a fresh login and supersedes the
/// module's previous one at once: ck-bus forgets the old key, so renewing it
/// is refused as superseded. Two connections that each requested their own
/// login would therefore keep retiring each other's. Core holds exactly one
/// bus connection, the reconnect loop in `start`, and that loop (directly or
/// through `renew_login`) is the only production caller. Any further
/// connection must use that loop's current login instead of calling this.
async fn issue_login(route: &impl LoginRoute) -> Result<Credential, String> {
    let credential: Credential = serde_json::from_value(
        route
            .call("ckbus.credential", json!({}))
            .await
            .map_err(|error| format!("ckbus.credential: {error}"))?,
    )
    .map_err(|e| e.to_string())?;
    credential.validate()?;
    Ok(credential)
}

/// Renew the login with `ckbus.credential_renew`. ck-bus renews an expired
/// login too, so expiry needs no special case. A revoked or superseded login
/// cannot be renewed: a new one is requested instead.
async fn renew_login(route: &impl LoginRoute, credential: &mut Credential) -> Result<(), String> {
    let result = route
        .call(
            "ckbus.credential_renew",
            json!({"credential_public":credential.credential_public}),
        )
        .await
        .map_err(|error| format!("ckbus.credential_renew: {error}"));
    match result {
        Err(e) if fresh_required(&e) => {
            *credential = issue_login(route).await?;
            Ok(())
        }
        Err(e) => Err(e),
        Ok(v) => credential.apply(serde_json::from_value(v).map_err(|e| e.to_string())?),
    }
}

fn fresh_required(error: &str) -> bool {
    error.contains("ckbus_credential_superseded") || error.contains("ckbus_credential_revoked")
}

/// Why `connect` could not establish core's NATS connection.
#[derive(Debug)]
enum ConnectError {
    /// The connection settings derived from the login were invalid.
    Setup(String),
    /// ck-bus did not sign the server's nonce. The text is ck-bus's error,
    /// which names its refusal code.
    Signing(String),
    /// The NATS connect failed after signing. `BusError::Denied` is the
    /// server refusing the login itself ("Authorization Violation"), for
    /// example because its revocation reached the server.
    Nats(BusError),
}
impl std::fmt::Display for ConnectError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Setup(error) | Self::Signing(error) => f.write_str(error),
            Self::Nats(error) => error.fmt(f),
        }
    }
}

/// How one attempt to establish and serve core's bus link failed.
#[derive(Debug)]
enum AttemptError {
    /// The NATS connect failed.
    Connect(ConnectError),
    /// Any other step failed: obtaining the login, the retention check, or
    /// serving. The text is reported as is.
    Other(String),
}
impl std::fmt::Display for AttemptError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Connect(error) => write!(f, "not connected: {error}"),
            Self::Other(error) => f.write_str(error),
        }
    }
}

/// What the reconnect loop does with core's login between attempts.
///
/// - ck-bus answered revoked or superseded: request a new login.
/// - The server refused the connect: renew the login once and reconnect with
///   the renewed JWT. If the server refuses that JWT too, a renewal cannot fix
///   this login, so request a new one.
/// - Anything else (ck-bus not ready, signing failed, a dropped link): keep
///   the login and retry under the reconnect backoff.
#[derive(Debug, Default)]
struct LoginRecovery {
    /// The server refused the current JWT; renew it before the next connect.
    renew_due: bool,
    /// The JWT the next connect presents was renewed because the server
    /// refused the previous one.
    renewed_after_refusal: bool,
}
impl LoginRecovery {
    /// Make sure a login exists and is fit to present: request one when none
    /// is held, and renew it when it is near (or past) expiry or the server
    /// refused it.
    async fn prepare(
        &mut self,
        route: &impl LoginRoute,
        credential: &mut Option<Credential>,
    ) -> Result<(), String> {
        let c = match credential {
            Some(c) => c,
            None => {
                *self = Self::default();
                credential.insert(issue_login(route).await?)
            }
        };
        if self.renew_due || c.exp - now_ms() / 1000 <= 300 {
            renew_login(route, c).await?;
            if self.renew_due {
                self.renew_due = false;
                self.renewed_after_refusal = true;
            }
        }
        Ok(())
    }

    /// Decide the next login step from how an attempt ended. `connected` is
    /// whether the attempt's connect was accepted.
    fn after_attempt(
        &mut self,
        result: &Result<(), AttemptError>,
        connected: bool,
        credential: &mut Option<Credential>,
    ) {
        if connected {
            // The server accepted this login; a later refusal starts over.
            self.renewed_after_refusal = false;
        }
        let Err(error) = result else { return };
        // ck-bus refusals are recognised by the codes in ck-bus's own error
        // text; the server's refusal by its typed error.
        let ckbus_error = match error {
            AttemptError::Connect(ConnectError::Nats(BusError::Denied { .. })) => {
                if self.renewed_after_refusal {
                    *credential = None;
                } else {
                    self.renew_due = true;
                }
                return;
            }
            AttemptError::Connect(ConnectError::Signing(error)) | AttemptError::Other(error) => {
                error
            }
            AttemptError::Connect(ConnectError::Setup(_) | ConnectError::Nats(_)) => return,
        };
        if fresh_required(ckbus_error) {
            *credential = None;
        }
    }
}
/// How many times a NATS client reconnects by itself before it closes.
///
/// `start`'s loop owns reconnection: when the link drops it builds a new client,
/// with a new login when ck-bus has forgotten the old one. async-nats reads
/// `max_reconnects(0)` as unlimited, so a client that the loop has already
/// replaced kept reconnecting in the background forever with its old login:
/// after a ck-bus restart, ck-bus refused its nonce every few seconds
/// (`ckbus_credential_superseded`), hundreds of times an hour. One attempt still
/// rides out a brief blip on a live client; after that the client closes, the
/// loop sees it disconnected, and nothing is left reconnecting on its own.
const CLIENT_RECONNECTS: usize = 1;

async fn connect(
    route: Arc<CredentialRoute>,
    credential: Credential,
) -> Result<BusClient, ConnectError> {
    let key = credential.credential_public.clone();
    let jwt = credential.jwt.clone();
    let auth_error = Arc::new(std::sync::Mutex::new(None::<String>));
    let callback_error = auth_error.clone();
    let options = async_nats::ConnectOptions::with_auth_callback(move |nonce| {
        let route = route.clone();
        let key = key.clone();
        let jwt = jwt.clone();
        let callback_error = callback_error.clone();
        // The SDK's transport futures are Send, while NATS also requires Sync.
        let task = tokio::spawn(async move {
            let mut last = String::new();
            for attempt in 0..=3 {
                match route.sign(&key, &nonce).await {
                    Ok(signature) => {
                        let mut auth = async_nats::Auth::new();
                        auth.jwt = Some(jwt);
                        auth.signature = Some(signature);
                        return Ok(auth);
                    }
                    Err(e) => {
                        last = e;
                        if fresh_required(&last) || last.contains("ckbus_generation_not_live") {
                            break;
                        }
                        if attempt < 3 {
                            tokio::time::sleep(Duration::from_millis(100)).await;
                        }
                    }
                }
            }
            *callback_error.lock().unwrap() = Some(last.clone());
            Err(async_nats::AuthError::new(last))
        });
        async move {
            task.await
                .map_err(|error| async_nats::AuthError::new(error.to_string()))?
        }
    })
    .max_reconnects(CLIENT_RECONNECTS)
    .connection_timeout(Duration::from_secs(2));
    // `start` retries disconnected clients and reconnects after credential renewal.
    // Every connection authenticates with the current JWT and a fresh nonce signature.
    let connection = NatsConnection::connect(
        &credential.server_url,
        options,
        ConnectConfig::new(&credential.credential_public)
            .map_err(|e| ConnectError::Setup(e.to_string()))?,
    )
    .await
    .map_err(|e| match auth_error.lock().unwrap().clone() {
        Some(signing) => ConnectError::Signing(signing),
        None => ConnectError::Nats(e),
    })?;
    Ok(BusClient {
        connection,
        account: AccountNames::derive(&credential.acct)
            .map_err(|e| ConnectError::Setup(e.to_string()))?,
    })
}
struct AbortOnDrop<T>(tokio::task::JoinHandle<T>);
impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

fn mark_connected(health: &health::SharedHealth) {
    let mut h = health.lock().unwrap();
    h.connected = true;
    h.ever_connected = true;
    h.last_error = None;
    h.bus_client.clear();
}

/// End a connection whose user JWT has expired. Once the broker has accepted the
/// socket, a failed renewal leaves it serving on the old JWT, but only until that
/// JWT's expiry: past it the connection must end so the link reconnects with a
/// renewed or freshly issued credential, instead of relying on the broker to
/// notice the expiry and disconnect.
fn expiry_stop(exp_s: i64, now_ms: i64, renewal_error: Option<&str>) -> Result<(), String> {
    if exp_s > now_ms / 1000 {
        return Ok(());
    }
    Err(format!(
        "credential expired: renewal failed: {}",
        renewal_error.unwrap_or("no renewal attempt succeeded")
    ))
}

/// First reconnect delay, and the cap the doubling delay stops at.
const RECONNECT_BASE_MS: u64 = 250;
const RECONNECT_MAX_MS: u64 = 30_000;
/// How long a connection must keep serving before its end counts as a fresh
/// disconnect rather than one more failed attempt. Connecting is not proof of a
/// working link: one that authenticates and then fails at once (a refused durable
/// bind, an immediate broker disconnect) would otherwise reconnect at the base
/// delay forever.
const RECONNECT_HEALTHY_MS: i64 = 60_000;

/// The delay between attempts to (re)establish core's bus link. It doubles after
/// every attempt up to `RECONNECT_MAX_MS`, carries -20%..+20% jitter, and returns
/// to `RECONNECT_BASE_MS` only after a connection served for `RECONNECT_HEALTHY_MS`.
struct ReconnectBackoff {
    delay_ms: u64,
    ceiling_reported: bool,
}
impl ReconnectBackoff {
    fn new() -> Self {
        Self {
            delay_ms: RECONNECT_BASE_MS,
            ceiling_reported: false,
        }
    }
    /// How long to wait before the next attempt. `served_ms` is how long the
    /// attempt's connection served, `None` when it never connected; `jitter` is
    /// a value in 0..=100 that scales the delay from 80% to 120%.
    fn after_attempt(&mut self, served_ms: Option<i64>, jitter: u64) -> Duration {
        self.after_attempt_with(served_ms, jitter, || {
            tracing::warn!("bus.link.backoff_ceiling");
        })
    }
    fn after_attempt_with(
        &mut self,
        served_ms: Option<i64>,
        jitter: u64,
        on_ceiling: impl FnOnce(),
    ) -> Duration {
        if served_ms.is_some_and(|ms| ms >= RECONNECT_HEALTHY_MS) {
            self.delay_ms = RECONNECT_BASE_MS;
            self.ceiling_reported = false;
        }
        let sleep = Duration::from_millis(self.delay_ms * (200 + jitter.min(100)) / 250);
        if self.delay_ms == RECONNECT_MAX_MS && !self.ceiling_reported {
            on_ceiling();
            self.ceiling_reported = true;
        }
        self.delay_ms = (self.delay_ms * 2).min(RECONNECT_MAX_MS);
        sleep
    }
}

/// Drain the outbox and consume core's ROOM durable over one connection until it
/// fails. With `renewal`, the credential is renewed before it expires and `Ok(())`
/// asks the caller to reconnect with the renewed credential.
async fn serve(
    bus: &BusClient,
    store: &Arc<AlfonsoCoreStore>,
    manager: &Arc<ManagerRuntime>,
    health: &health::SharedHealth,
    renewal: Option<(&CredentialRoute, &mut Credential)>,
) -> Result<(), String> {
    let result = ClientSocket
        .monitor(
            health,
            bus.connection.connection_state(),
            serve_connected(bus, store, manager, health, renewal),
        )
        .await;
    ClientSocket.finished(
        health,
        bus.connection.client().connection_state(),
        result.is_ok(),
    );
    result
}

async fn serve_connected(
    bus: &BusClient,
    store: &Arc<AlfonsoCoreStore>,
    manager: &Arc<ManagerRuntime>,
    health: &health::SharedHealth,
    mut renewal: Option<(&CredentialRoute, &mut Credential)>,
) -> Result<(), String> {
    let _entorhinal_watch = entorhinal_changes::spawn(
        bus.connection.clone(),
        &bus.account,
        manager.entorhinal_changes(),
    );
    let _ability_access_watch = AbortOnDrop(tokio::spawn(ability_access_events::watch(
        bus.connection.clone(),
        bus.account.clone(),
        Arc::clone(store),
    )));
    let scheduler = Arc::clone(manager);
    let _preferences = AbortOnDrop(tokio::spawn(preference_hints::watch(
        bus.connection.clone(),
        bus.account.clone(),
        move |received_at| scheduler.routing_preferences_changed_at(received_at),
    )));
    match bus
        .account
        .module_bucket_name(CORE_MODULE_ID, session_liveness::BUCKET_NAME)
    {
        Ok(bucket) => {
            manager
                .session_liveness_emitter()
                .connect_session_liveness_kv(
                    bus.connection.clone(),
                    bucket,
                    &manager.shared_projects_consumer(),
                )
                .await;
        }
        Err(error) => {
            tracing::warn!(%error, "session liveness KV not started: the bucket name could not be derived; Entorhinal reads every session as unknown until it is")
        }
    }
    // The flow-template task (TemplateTracker::run) keeps core's retained
    // template watches in step with basal: it reconciles them against basal's
    // live-instance snapshot, and applies the flow-instance lifecycle notices
    // that the EVENT durable's consumer loop below queues for it.
    let tracker = manager.flows.flow_template_tracker();
    let reconcile_tracker = Arc::clone(&tracker);
    let mut template_events =
        AbortOnDrop(tokio::spawn(async move { reconcile_tracker.run().await }));
    let room_stream = bus.account.streams().room.clone();
    let cursor = bus
        .bind(&room_stream, DurableOwner::Module(CORE_MODULE_ID))
        .await
        .map_err(|error| format!("bind refused: {error}"))?;
    health.lock().unwrap().room_consumer_up();
    let mut consumer = AbortOnDrop(tokio::spawn(room_consumer::run(
        Arc::clone(manager),
        bus.account.clone(),
        cursor,
    )));
    let publisher = publisher::NatsPublisher(async_nats::jetstream::new(bus.connection.client()));
    let mut handoff = bus
        .local_box_id()
        .map(|_| handoff::PassSchedule::new(store));
    let _handoff_readers = if let Some(handoff) = &handoff {
        cortexkit_bus_naming::federation_consumer_specs(&bus.account, CORE_MODULE_ID)
            .map_err(|e| e.to_string())?
            .into_iter()
            .map(|spec| {
                AbortOnDrop(tokio::spawn(handoff::read_loop(
                    async_nats::jetstream::new(bus.connection.client()),
                    Arc::clone(store),
                    bus.account.account().to_owned(),
                    spec.consumer,
                    handoff.received_signal(),
                )))
            })
            .collect::<Vec<_>>()
    } else {
        Vec::new()
    };
    let mut outbox = outbox_pass::OutboxPass::new(store, Instant::now());
    let mut agents = agent_durables::AgentConsumers::default();
    let mut next_agents_refresh = 0;
    let mut next_renew_attempt = 0;
    let mut last_renew_error: Option<String> = None;
    // Broca's run events and Basal's flow-instance lifecycle events ride core's
    // EVENT durable. Its outage only slows short calls and worker status reads
    // to their fallback polls, and leaves template watches to the snapshot
    // reconcile, so it never ends this connection: the bind is retried here
    // instead.
    let run_events = Arc::clone(&manager.core_ctx.broca_run_events);
    let event_stream = bus.account.streams().event.clone();
    let event_subjects = event_cursor::core_event_filter(&bus.account)?;
    let mut run_event_task: Option<AbortOnDrop<String>> = None;
    let mut next_event_bind = 0;
    let mut next_event_lag = 0;
    loop {
        if run_event_task
            .as_ref()
            .is_some_and(|task| task.0.is_finished())
        {
            let mut task = run_event_task.take().expect("checked above");
            let reason = match (&mut task.0).await {
                Ok(reason) => {
                    health
                        .lock()
                        .unwrap()
                        .event_feed
                        .failed(std::time::Instant::now());
                    reason
                }
                Err(error) => error.to_string(),
            };
            run_events.detached(reason);
        }
        if run_event_task.is_none() && now_ms() >= next_event_bind {
            match event_cursor::NatsEventCursor::bind(
                async_nats::jetstream::new(bus.connection.client()),
                &event_stream,
                event_subjects.clone(),
            )
            .await
            {
                Ok(cursor) => {
                    health.lock().unwrap().event_feed.clear();
                    run_events.attached();
                    let delivery = cursor
                        .supports_flow_version_changes(&bus.account)
                        .then(|| manager.flows.attach_revocation_delivery());
                    let run = broca_run_events::run(
                        cursor,
                        Arc::clone(&run_events),
                        Arc::clone(&tracker),
                        event_readers::Readers {
                            handler: manager.clone(),
                            cadence: Arc::clone(&manager.event_cadence),
                        },
                        bus.account.clone(),
                    );
                    run_event_task = Some(AbortOnDrop(tokio::spawn(async move {
                        let _delivery = delivery;
                        run.await
                    })));
                    next_event_lag = 0;
                }
                Err(error) => {
                    health
                        .lock()
                        .unwrap()
                        .event_feed
                        .failed(std::time::Instant::now());
                    run_events.detached(format!("run event durable bind refused: {error}"))
                }
            }
            next_event_bind = now_ms() + 10_000;
        }
        if run_event_task.is_some() && now_ms() >= next_event_lag {
            match run_event_lag(bus, &event_stream).await {
                Ok((lag, ack_pending)) => run_events.set_lag(lag, ack_pending),
                Err(error) => tracing::debug!(%error, "bus.broca_run_events.lag_unavailable"),
            }
            next_event_lag = now_ms() + 10_000;
        }
        if now_ms() >= next_agents_refresh {
            let route = renewal.as_ref().map(|(route, _)| *route);
            if let Err(error) = agents.refresh(bus, manager, route, health, now_ms()).await {
                health.lock().unwrap().wake_consumer_down(now_ms(), error);
            }
            next_agents_refresh = now_ms() + 1_000;
        }
        if bus.connection.client().connection_state() != async_nats::connection::State::Connected {
            return Err("bus disconnected".to_owned());
        }
        if consumer.0.is_finished() {
            let reason = (&mut consumer.0)
                .await
                .unwrap_or_else(|error| error.to_string());
            return Err(format!("loop stopped: {reason}"));
        }
        if template_events.0.is_finished() {
            let reason = (&mut template_events.0).await.map_err(|e| e.to_string())?;
            return Err(format!("template event loop stopped: {reason:?}"));
        }
        if let Some((route, c)) = renewal.as_mut() {
            if c.exp - now_ms() / 1000 <= 300 && now_ms() >= next_renew_attempt {
                match renew_login(*route, c).await {
                    Ok(()) => {
                        bus.connection
                            .client()
                            .drain()
                            .await
                            .map_err(|e| e.to_string())?;
                        return Ok(());
                    }
                    Err(error) => {
                        // The broker already authenticated this socket with the vault-signed user JWT.
                        // An unavailable signing service does not revoke that JWT: keep publishing
                        // while retrying renewal, but stop when its expiry is reached (checked below).
                        health.lock().unwrap().last_error = Some(error.clone());
                        last_renew_error = Some(error);
                        next_renew_attempt = now_ms() + 10_000;
                    }
                }
            }
            expiry_stop(c.exp, now_ms(), last_renew_error.as_deref())?;
        }
        // Bound each batch so a busy outbox cannot postpone credential renewal.
        if let Some((schedule, handoff_after)) = handoff
            .as_mut()
            .and_then(|schedule| schedule.due(Instant::now()).map(|after| (schedule, after)))
        {
            let store = Arc::clone(store);
            let account = bus.account.account().to_owned();
            match tokio::task::spawn_blocking(move || {
                handoff::pass(store, &account, handoff_after, now_ms())
            })
            .await
            {
                Ok(Ok(after)) => schedule.completed(after),
                Ok(Err(error)) => tracing::warn!(%error, "cross-computer hand-off pass failed"),
                Err(error) => {
                    tracing::warn!(%error, "cross-computer hand-off pass stopped unexpectedly")
                }
            }
        }
        if let Err(error) = outbox
            .drain_if_due(store, &bus.account, &publisher, || {
                (Instant::now(), now_ms())
            })
            .await
        {
            // Store and publication availability failures end this batch,
            // not the connection or its independently running consumers.
            crate::log_throttle::throttled!(warn, "bus.outbox_retry", error.to_string(); %error, "bus.outbox.retry");
            health.lock().unwrap().last_error = Some(error);
        }
        if let Some(Err(error)) = prune_outbox(
            &manager.bus_maintenance,
            store.clone(),
            Instant::now(),
            now_ms(),
        )
        .await?
        {
            crate::log_throttle::throttled!(warn, "bus.outbox_prune", error.to_string(); %error, "bus.outbox.prune_retry");
            health.lock().unwrap().last_error = Some(error);
        }
        outbox.wait_for_service_or_outbox().await;
    }
}

/// The durable's backlog (`num_pending`) and unacknowledged deliveries, for health.
async fn run_event_lag(bus: &BusClient, stream: &str) -> Result<(u64, usize), String> {
    let context = async_nats::jetstream::new(bus.connection.client());
    let durable = AccountNames::module_consumer_name(CORE_MODULE_ID).map_err(|e| e.to_string())?;
    let consumer = tokio::time::timeout(
        Duration::from_secs(2),
        context.get_consumer_from_stream::<async_nats::jetstream::consumer::pull::Config, _, _>(
            durable, stream,
        ),
    )
    .await
    .map_err(|_| "run event durable info timeout".to_owned())?
    .map_err(|e| e.to_string())?;
    let info = consumer.cached_info();
    Ok((info.num_pending, info.num_ack_pending))
}

/// The hub that core's EVENT consumer feeds with the runners' run events.
pub fn run_events(manager: &ManagerRuntime) -> &Arc<broca_run_events::BrocaRunEvents> {
    &manager.core_ctx.broca_run_events
}

pub fn start(
    store: Arc<AlfonsoCoreStore>,
    manager: Arc<ManagerRuntime>,
    path: PathBuf,
    health: health::SharedHealth,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        // Refresh store counters even while the bus is disconnected.
        let _refresh = AbortOnDrop(tokio::spawn(store_health::run(
            Arc::clone(&store),
            Arc::clone(&manager.bus_maintenance),
            Arc::clone(&health),
        )));
        // Rooms are delivered only by the ROOM consumer, so health counts its
        // outage from boot until it first binds.
        health
            .lock()
            .unwrap()
            .room_consumer_down(now_ms(), "no credential yet");
        health
            .lock()
            .unwrap()
            .wake_consumer_down(now_ms(), "no credential yet");
        health.lock().unwrap().broca_run_events = Some(manager.core_ctx.broca_run_events.clone());
        manager
            .core_ctx
            .broca_run_events
            .detached("no credential yet");
        // Room-mention pushes are queued with each committed post and sent
        // from this loop, so it runs whichever bus serves the daemon.
        let _hub_push = AbortOnDrop(tokio::spawn(room_hub::recover_pushes(
            store.clone(),
            manager.clone(),
        )));
        let _board_proposals = AbortOnDrop(tokio::spawn(room_board_proposals::run(
            store.clone(),
            manager.clone(),
        )));
        #[cfg(debug_assertions)]
        if let Some(test_bus) = test_bus::from_env() {
            test_bus::run(test_bus, store, manager, path, health).await;
            return;
        }
        let _room_hub = AbortOnDrop(tokio::spawn(room_hub::run(
            store.clone(),
            path.clone(),
            health.clone(),
        )));
        let mut backoff = ReconnectBackoff::new();
        let mut credential: Option<Credential> = None;
        let mut login = LoginRecovery::default();
        let mut reported_errors = HashSet::new();
        loop {
            let mut connected_at: Option<i64> = None;
            let result = async {
                let no_credential = |error: String| {
                    ClientSocket.failed(&health);
                    AttemptError::Other(format!("no credential: {error}"))
                };
                let route = Arc::new(
                    CredentialRoute::connect(path.clone())
                        .await
                        .map_err(no_credential)?,
                );
                login
                    .prepare(&*route, &mut credential)
                    .await
                    .map_err(no_credential)?;
                let c = credential.as_mut().expect("prepare leaves a login");
                check_retention(&c.acct, 30)
                    .map_err(|error| AttemptError::Other(format!("retention refused: {error}")))?;
                let bus = connect(route.clone(), c.clone())
                    .await
                    .inspect_err(|error| {
                        if !matches!(error, ConnectError::Setup(_)) {
                            ClientSocket.failed(&health);
                        }
                    })
                    .map_err(AttemptError::Connect)?;
                mark_connected(&health);
                connected_at = Some(now_ms());
                serve(&bus, &store, &manager, &health, Some((&route, c)))
                    .await
                    .map_err(AttemptError::Other)
            }
            .await;
            let served_ms = connected_at.map(|at| now_ms().saturating_sub(at));
            login.after_attempt(&result, connected_at.is_some(), &mut credential);
            if let Some(error) = record_disconnect(
                &health,
                &manager.core_ctx.broca_run_events,
                &result,
                &mut reported_errors,
            ) {
                eprintln!("[{PREFRONTAL_MODULE_ID}] bus link unavailable: {error}; retrying with backoff (logged once per distinct reason)");
            }
            let jitter = now_ms().unsigned_abs() % 101;
            tokio::time::sleep(backoff.after_attempt(served_ms, jitter)).await;
        }
    })
}

/// Keep the reason for fallback polling even when the consumer was already
/// detached. Source-transition logs alone hide failures before the first login.
fn record_disconnect(
    health: &health::SharedHealth,
    run_events: &broca_run_events::BrocaRunEvents,
    result: &Result<(), AttemptError>,
    reported_errors: &mut HashSet<String>,
) -> Option<String> {
    let reason = match result {
        Err(error) => error.to_string(),
        Ok(()) => "reconnecting after credential renewal".to_owned(),
    };
    run_events.detached(reason.clone());
    let mut h = health.lock().unwrap();
    h.connected = false;
    h.wake_consumer_down(now_ms(), reason.clone());
    h.room_consumer_down(now_ms(), reason.clone());
    if result.is_err() {
        h.last_error = Some(reason.clone());
        // An error text can carry changing parts (a channel number, a deadline),
        // so a long outage could otherwise log every attempt and grow this set
        // without end. Past the cap, health still names the latest failure.
        if reported_errors.len() >= MAX_REPORTED_BUS_ERRORS {
            return None;
        }
        return reported_errors.insert(reason.clone()).then_some(reason);
    }
    None
}

/// Distinct bus failure reasons logged per process before the log goes quiet.
const MAX_REPORTED_BUS_ERRORS: usize = 32;

/// The real-daemon e2e rig runs core under a subc daemon with no ck-bus, so
/// nothing can issue core a credential and room delivery, which runs only from
/// the bus, would never happen there. Debug builds therefore accept a loopback
/// nats-server and an account name from the environment instead. This module is
/// compiled out of release builds, so a release binary has no code that reads
/// these variables.
#[cfg(debug_assertions)]
mod test_bus {
    use super::*;
    const URL: &str = "PREFRONTAL_CORE_TEST_BUS_URL";
    const ACCT: &str = "PREFRONTAL_CORE_TEST_BUS_ACCT";
    /// Inbox token for the unauthenticated test connection; no credential exists.
    const TEST_CREDENTIAL_PUBLIC: &str = "UPREFRONTALTESTBUS";

    pub(super) struct TestBus {
        url: String,
        account: AccountNames,
    }

    pub(super) fn from_env() -> Option<Result<TestBus, String>> {
        let url = std::env::var(URL).ok()?;
        let acct = std::env::var(ACCT).unwrap_or_default();
        Some(validate(url, &acct))
    }

    pub(super) fn validate(url: String, acct: &str) -> Result<TestBus, String> {
        // Only a server on this machine: the test connection carries no credential.
        let port = url
            .strip_prefix("nats://127.0.0.1:")
            .or_else(|| url.strip_prefix("nats://[::1]:"))
            .ok_or_else(|| {
                format!("{URL} must be nats://127.0.0.1:<port> or nats://[::1]:<port>")
            })?;
        port.parse::<u16>()
            .ok()
            .filter(|port| *port != 0)
            .ok_or_else(|| format!("{URL} has an invalid port"))?;
        let account = AccountNames::derive(acct).map_err(|e| format!("{ACCT}: {e}"))?;
        Ok(TestBus { url, account })
    }

    pub(super) async fn run(
        test_bus: Result<TestBus, String>,
        store: Arc<AlfonsoCoreStore>,
        manager: Arc<ManagerRuntime>,
        path: PathBuf,
        health: health::SharedHealth,
    ) {
        let test_bus = match test_bus {
            Ok(test_bus) => test_bus,
            Err(error) => {
                eprintln!("[{PREFRONTAL_MODULE_ID}] bus: test bus refused: {error}");
                let mut h = health.lock().unwrap();
                h.room_consumer_down(
                    now_ms(),
                    format!("no credential: test bus refused: {error}"),
                );
                h.last_error = Some(error);
                return;
            }
        };
        eprintln!(
            "[{PREFRONTAL_MODULE_ID}] bus: debug build using test bus {} for account {}; no credential is requested",
            test_bus.url,
            test_bus.account.account()
        );
        // The same loopback server stands in for the shared rooms hub.
        let _room_hub = AbortOnDrop(tokio::spawn(room_hub::test_bus_hub::run(
            store.clone(),
            test_bus.url.clone(),
            path,
            health.clone(),
        )));
        loop {
            let result = async {
                check_retention(test_bus.account.account(), 30)?;
                let connection = NatsConnection::connect(
                    test_bus.url.as_str(),
                    async_nats::ConnectOptions::new()
                        .max_reconnects(CLIENT_RECONNECTS)
                        .connection_timeout(Duration::from_secs(2)),
                    ConnectConfig::new(TEST_CREDENTIAL_PUBLIC).map_err(|e| e.to_string())?,
                )
                .await
                .inspect_err(|_| ClientSocket.failed(&health))
                .map_err(|e| format!("not connected: {e}"))?;
                let bus = BusClient {
                    connection,
                    account: test_bus.account.clone(),
                };
                mark_connected(&health);
                serve(&bus, &store, &manager, &health, None).await
            }
            .await;
            manager
                .core_ctx
                .broca_run_events
                .detached("bus disconnected");
            {
                let mut h = health.lock().unwrap();
                h.connected = false;
                h.wake_consumer_down(now_ms(), "bus disconnected");
                let reason = result.err().unwrap_or_else(|| "serve returned".to_owned());
                h.room_consumer_down(now_ms(), reason.clone());
                h.last_error = Some(reason);
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }
}
#[cfg(test)]
mod tests {
    /// async-nats reads a reconnect limit of 0 as "no limit", which left replaced
    /// clients reconnecting forever. The limit `connect` uses must be a real one.
    #[test]
    fn replaced_clients_stop_reconnecting_by_themselves() {
        let options = |limit| {
            format!(
                "{:?}",
                async_nats::ConnectOptions::new().max_reconnects(limit)
            )
        };
        assert!(
            options(0).contains("\"max_reconnects\": None"),
            "0 means unlimited in async-nats"
        );
        assert!(
            options(super::CLIENT_RECONNECTS).contains(&format!(
                "\"max_reconnects\": Some({})",
                super::CLIENT_RECONNECTS
            )),
            "{}",
            options(super::CLIENT_RECONNECTS)
        );
    }

    use super::*;

    #[tokio::test]
    async fn board_receipts_prune_on_the_outbox_cadence() {
        use prefrontal_core::rooms::{BoardPostInput, RoomIdentity};
        use prefrontal_core_store::agent_registry::AgentRole;

        let root = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
        let path = root.path().join("store.db");
        let descriptor =
            prefrontal_core_store::dev_descriptor("bus-board-prune", path.to_string_lossy());
        let store = Arc::new(AlfonsoCoreStore::open(&descriptor).unwrap());
        store
            .seed_board_boot_agent_for_tests("ag_head", "head", AgentRole::Head)
            .unwrap();
        let start = Instant::now();
        let maintenance = std::sync::Mutex::new(Maintenance::default());
        let timestamp = 10 * 24 * 60 * 60 * 1_000;
        prune_outbox(&maintenance, store.clone(), start, timestamp)
            .await
            .unwrap()
            .unwrap()
            .unwrap();

        for (send_id, written_at) in [("expired", 1), ("fresh", timestamp)] {
            let post: BoardPostInput = serde_json::from_value(serde_json::json!({
                "lane":"status", "text":"held", "sendId":send_id, "now":written_at,
            }))
            .unwrap();
            store
                .board_owner_post(&RoomIdentity::new("opencode", "head"), &post)
                .unwrap();
        }
        let conn = rusqlite::Connection::open(path).unwrap();
        let count = || -> i64 {
            conn.query_row("SELECT COUNT(*) FROM board_request_receipt", [], |r| {
                r.get(0)
            })
            .unwrap()
        };
        assert!(prune_outbox(
            &maintenance,
            store.clone(),
            start + Duration::from_secs(30),
            timestamp + 30_000
        )
        .await
        .unwrap()
        .is_none());
        assert_eq!(count(), 2);
        prune_outbox(
            &maintenance,
            store,
            start + Duration::from_secs(3_600),
            timestamp + 3_600_000,
        )
        .await
        .unwrap()
        .unwrap()
        .unwrap();
        assert_eq!(count(), 1);
        let send_id: String = conn
            .query_row("SELECT send_id FROM board_request_receipt", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(send_id, "fresh");
    }

    #[tokio::test]
    async fn outbox_prunes_once_per_interval_not_per_delivery_batch() {
        use prefrontal_core_store::bus_outbox::OUTBOX_RETENTION_MS;

        let root = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
        let path = root.path().join("store.db");
        let store = Arc::new(
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                "bus-prune-cadence-test",
                path.to_string_lossy().into_owned(),
            ))
            .unwrap(),
        );
        let conn = rusqlite::Connection::open(&path).unwrap();
        let maintenance = std::sync::Mutex::new(Maintenance::default());
        let start = Instant::now();
        conn.execute_batch(
            "WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<13200)
             INSERT INTO bus_outbox(msg_id,family,subject,object_kind,object_key,created_at,published_at,stream_seq)
             SELECT 'published-'||x,'room','ck.room','room_events','room',1,1+((x-1)/55)*30000,x FROM n;
             INSERT INTO bus_outbox(msg_id,family,object_kind,object_key,created_at)
             VALUES ('pending','room','room_events','room',1);",
        )
        .unwrap();
        let before = store.writer_access_call_count();
        let mut passes = Vec::new();
        // Fifty-five published rows age out every 30 seconds. Keep the same
        // maintenance state throughout, as the real bus does across reconnects.
        for tick in 0..=240 {
            if let Some(result) = prune_outbox(
                &maintenance,
                store.clone(),
                start + Duration::from_secs(tick * 30),
                OUTBOX_RETENTION_MS + 1 + (tick * 30_000) as i64,
            )
            .await
            .unwrap()
            {
                passes.push((tick, result.unwrap()));
            }
            if tick == 119 {
                assert!(store.bus_lookup("published-1").unwrap().is_some());
            }
            if tick == 120 {
                assert!(store.bus_lookup("published-6600").unwrap().is_none());
                assert!(store.bus_lookup("published-6601").unwrap().is_some());
            }
        }
        assert_eq!(passes, [(0, 0), (120, 6_600), (240, 6_600)]);
        // Two passes of 6,600 rows in 32-row holds (207 each), plus up to three
        // board receipt batches: still bounded per pass, not per delivery batch.
        assert!(store.writer_access_call_count() - before <= 417);
        assert!(store.bus_lookup("published-13200").unwrap().is_none());
        assert_eq!(store.bus_pending().unwrap().unwrap().msg_id, "pending");
    }

    #[test]
    fn bus_retention_refuses_23_hours_against_24_hour_stream() {
        let names = AccountNames::derive("box_test").unwrap();
        let stream = shipped_streams(&names)
            .into_iter()
            .find(|s| s.name.ends_with("_ROOM"))
            .unwrap();
        assert!(validate_store_retention(&stream, Duration::from_secs(23 * 3600)).is_err());
        assert!(check_retention("box_test", 0).is_err());
        assert!(check_retention("box_test", 30).is_ok());
    }
    #[cfg(debug_assertions)]
    #[tokio::test(flavor = "multi_thread")]
    async fn outbox_failures_do_not_stop_connected_serve_or_room_consumer() {
        use async_nats::jetstream::consumer::{pull, AckPolicy};
        use cortexkit_bus_trait::StreamCursor;
        use prefrontal_core::rooms::{store::RoomStore, CreateRoomInput, RoomIdentity};
        use prefrontal_core_store::bus_outbox::{write_outbox, OutboxRow};
        let server = match prefrontal_bus_rig::ServerDiscovery::discover() {
            prefrontal_bus_rig::ServerDiscovery::Available(server) => server,
            prefrontal_bus_rig::ServerDiscovery::Skipped(skip) => {
                eprintln!(
                    "outbox_failures_do_not_stop_connected_serve_or_room_consumer: skipped: {}",
                    skip.reason
                );
                return;
            }
        };
        let root = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener);
        let mut child = tokio::process::Command::new(server.binary)
            .args(["-js", "-a", "127.0.0.1", "-p", &port.to_string(), "-sd"])
            .arg(root.path().join("nats"))
            .kill_on_drop(true)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap();
        let url = format!("nats://127.0.0.1:{port}");
        let connection = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if let Ok(connection) = NatsConnection::connect(
                    url.as_str(),
                    async_nats::ConnectOptions::new().max_reconnects(0),
                    ConnectConfig::new("UPREFRONTALTESTBUS").unwrap(),
                )
                .await
                {
                    break connection;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        let names = AccountNames::derive("box_test").unwrap();
        let js = async_nats::jetstream::new(connection.client());
        let stream = js
            .create_stream(async_nats::jetstream::stream::Config {
                name: names.streams().room.clone(),
                subjects: vec![names.room_binding()],
                duplicate_window: Duration::from_secs(120),
                ..Default::default()
            })
            .await
            .unwrap();
        let durable = AccountNames::module_consumer_name(CORE_MODULE_ID).unwrap();
        stream
            .create_consumer(pull::Config {
                durable_name: Some(durable.clone()),
                filter_subject: names.room_binding(),
                ack_policy: AckPolicy::Explicit,
                ack_wait: Duration::from_millis(100),
                ..Default::default()
            })
            .await
            .unwrap();
        let path = root.path().join("store.db");
        let store = Arc::new(
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                "bus-isolation-test",
                path.to_string_lossy().into_owned(),
            ))
            .unwrap(),
        );
        let conn = rusqlite::Connection::open(&path).unwrap();
        for (id, subject, room) in [
            ("poison", None, "no_token"),
            ("blocked", Some("ck.box_test.unavailable"), "r"),
        ] {
            write_outbox(
                &conn,
                &OutboxRow {
                    outbox_seq: 0,
                    msg_id: id.into(),
                    family: "room".into(),
                    subject: subject.map(str::to_owned),
                    object_kind: "room_events".into(),
                    object_key: room.into(),
                    object_key2: Some("1".into()),
                    context_json: None,
                    payload_json: None,
                    created_at: now_ms(),
                    published_at: None,
                    stream_seq: None,
                    attempts: 0,
                    last_error: None,
                },
            )
            .unwrap();
        }
        let mut room = CreateRoomInput::meeting("bus progress", Vec::new());
        room.room_id = Some("r".into());
        room.mode = prefrontal_core::rooms::RoomKind::Channel;
        store
            .create_room(&RoomIdentity::new("opencode", "ses_creator"), &room)
            .unwrap();
        let valid = store
            .bus_room_announcements("r")
            .unwrap()
            .into_iter()
            .find(|row| row.msg_id != "blocked")
            .unwrap();
        let manager = Arc::new(ManagerRuntime::new_for_tests(
            store.clone(),
            root.path().join("conn.json"),
            path,
            root.path().to_path_buf(),
        ));
        let health: health::SharedHealth = Arc::new(std::sync::Mutex::new(Default::default()));
        let bus = Arc::new(BusClient {
            connection,
            account: names.clone(),
        });
        mark_connected(&health);
        let task = {
            let (bus, store, manager, health) =
                (bus.clone(), store.clone(), manager.clone(), health.clone());
            AbortOnDrop(tokio::spawn(async move {
                serve(&bus, &store, &manager, &health, None).await
            }))
        };
        let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
        loop {
            assert!(!task.0.is_finished(), "outbox failure terminated serve");
            if store.bus_lookup("blocked").unwrap().unwrap().attempts >= 2 {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "publisher did not retry"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert_eq!(store.bus_health().unwrap().quarantined_total, 1);
        assert!(health.lock().unwrap().room_consumer.consuming);
        // Publish a room announcement directly while the oldest pending row
        // targets a subject with no stream. Core must still consume the room
        // announcement. A second durable leaves it unacknowledged past AckWait
        // to exercise broker redelivery independently of the blocked publisher.
        stream
            .create_consumer(pull::Config {
                durable_name: Some(AccountNames::module_consumer_name("slow-observer").unwrap()),
                ack_policy: AckPolicy::Explicit,
                ack_wait: Duration::from_millis(100),
                ..Default::default()
            })
            .await
            .unwrap();
        let mut deliveries = bus
            .bind(&names.streams().room, DurableOwner::Module("slow-observer"))
            .await
            .unwrap();
        let mut valid = valid;
        valid.subject = Some(names.room_post("r").unwrap());
        let receipt = publisher::Publish::publish(
            &publisher::NatsPublisher(js.clone()),
            &valid,
            &store.bus_digest(&valid).unwrap(),
        )
        .await
        .unwrap();
        assert!(
            !receipt.duplicate(),
            "fixture room announcement must be stored"
        );
        let first = tokio::time::timeout(Duration::from_secs(5), deliveries.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        tokio::time::sleep(Duration::from_millis(150)).await;
        // A cursor owns one unsettled delivery. Rebind after its AckWait
        // expires rather than attempting a second pull on an active cursor.
        drop(deliveries);
        let mut deliveries = bus
            .bind(&names.streams().room, DurableOwner::Module("slow-observer"))
            .await
            .unwrap();
        let second = tokio::time::timeout(Duration::from_secs(5), deliveries.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(first.message.id, second.message.id);
        assert!(second.delivery_count >= 2);
        deliveries.ack().await.unwrap();
        loop {
            assert!(
                !task.0.is_finished(),
                "serve stopped during consumer delivery"
            );
            let info = stream.consumer_info(&durable).await.unwrap();
            if info.ack_floor.stream_sequence >= 1 && info.num_ack_pending == 0 {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "core consumer did not acknowledge valid ROOM traffic: {info:?}"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        js.create_stream(async_nats::jetstream::stream::Config {
            name: "CK_BOX_TEST_RECOVERED".into(),
            subjects: vec!["ck.box_test.unavailable".into()],
            ..Default::default()
        })
        .await
        .unwrap();
        loop {
            assert!(
                !task.0.is_finished(),
                "serve stopped before publisher recovery"
            );
            if store.bus_pending().unwrap().is_none() {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "publisher did not recover"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert_eq!(
            bus.connection.client().connection_state(),
            async_nats::connection::State::Connected
        );
        assert!(store
            .bus_lookup(&valid.msg_id)
            .unwrap()
            .unwrap()
            .published_at
            .is_some());
        drop(task);
        child.kill().await.unwrap();
    }
    /// The serve loop reports the room consumer down while its durable cannot be
    /// bound, up once it binds, and down again when the durable goes away.
    #[cfg(debug_assertions)]
    #[tokio::test(flavor = "multi_thread")]
    async fn bus_room_consumer_health_follows_the_durable_binding() {
        use async_nats::jetstream::consumer::{pull, AckPolicy};
        use prefrontal_bus_rig::ServerDiscovery;
        let server = match ServerDiscovery::discover() {
            ServerDiscovery::Available(server) => server,
            ServerDiscovery::Skipped(skip) => {
                eprintln!(
                    "bus_room_consumer_health_follows_the_durable_binding: skipped: {}",
                    skip.reason
                );
                return;
            }
        };
        let root = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener);
        let mut child = tokio::process::Command::new(server.binary)
            .args(["-js", "-a", "127.0.0.1", "-p", &port.to_string(), "-sd"])
            .arg(root.path().join("nats"))
            .kill_on_drop(true)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap();
        let url = format!("nats://127.0.0.1:{port}");
        let client = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if let Ok(client) = async_nats::connect(&url).await {
                    break client;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        let names = AccountNames::derive("box_test").unwrap();
        let js = async_nats::jetstream::new(client);
        let stream = js
            .create_stream(async_nats::jetstream::stream::Config {
                name: names.streams().room.clone(),
                subjects: vec![names.room_binding()],
                ..Default::default()
            })
            .await
            .unwrap();
        let durable = AccountNames::module_consumer_name(CORE_MODULE_ID).unwrap();
        let create_durable = || async {
            stream
                .create_consumer(pull::Config {
                    durable_name: Some(durable.clone()),
                    filter_subject: names.room_binding(),
                    ack_policy: AckPolicy::Explicit,
                    ..Default::default()
                })
                .await
                .unwrap();
        };

        let path = root.path().join("store.db");
        let store = Arc::new(
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                "bus-health-test",
                path.to_string_lossy().to_string(),
            ))
            .unwrap(),
        );
        let manager = Arc::new(ManagerRuntime::new_for_tests(
            Arc::clone(&store),
            root.path().join("conn.json"),
            path,
            root.path().to_path_buf(),
        ));
        let health: health::SharedHealth = Arc::new(std::sync::Mutex::new(Default::default()));
        let test_bus = test_bus::validate(url.clone(), "box_test");
        let task = AbortOnDrop(tokio::spawn(test_bus::run(
            test_bus,
            store,
            manager,
            root.path().join("conn.json"),
            Arc::clone(&health),
        )));
        let wait_for = |what: &'static str, check: fn(&health::RoomConsumerHealth) -> bool| {
            let health = Arc::clone(&health);
            async move {
                let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
                loop {
                    let state = health.lock().unwrap().room_consumer.clone();
                    if check(&state) {
                        return state;
                    }
                    assert!(tokio::time::Instant::now() < deadline, "{what}: {state:?}");
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
            }
        };

        // No durable yet: the consumer is down because the bind is refused.
        let refused = wait_for("bind refused", |s| s.reason.starts_with("bind refused")).await;
        assert!(!refused.consuming && refused.down_since.is_some());
        // ck-bus creates the durable: the next attempt binds and health recovers.
        create_durable().await;
        wait_for("bound", |s| s.consuming && s.down_since.is_none()).await;
        // The durable disappears under the running consumer: down again.
        stream.delete_consumer(&durable).await.unwrap();
        wait_for("down after delete", |s| {
            !s.consuming && s.down_since.is_some()
        })
        .await;
        create_durable().await;
        wait_for("bound again", |s| s.consuming).await;
        drop(task);
        child.kill().await.unwrap();
    }
    /// A link that connects and then fails at once (a refused durable bind) must
    /// keep backing off toward the cap; only a connection that served for the
    /// healthy interval earns the base delay back.
    #[test]
    fn bus_reconnect_backoff_resets_only_after_a_healthy_serve() {
        let ms = |d: Duration| d.as_millis() as u64;
        let mut backoff = ReconnectBackoff::new();
        // Jitter 50 scales the delay by exactly 1.0.
        let sleeps: Vec<u64> = (0..10)
            .map(|_| ms(backoff.after_attempt(Some(5), 50)))
            .collect();
        assert_eq!(
            sleeps,
            [250, 500, 1000, 2000, 4000, 8000, 16000, 30000, 30000, 30000],
            "a connection that failed right after connecting must not reset the backoff"
        );
        assert_eq!(ms(backoff.after_attempt(None, 50)), 30000);
        assert_eq!(
            ms(backoff.after_attempt(Some(RECONNECT_HEALTHY_MS - 1), 50)),
            30000
        );
        assert_eq!(
            ms(backoff.after_attempt(Some(RECONNECT_HEALTHY_MS), 50)),
            250
        );
        assert_eq!(ms(backoff.after_attempt(None, 50)), 500);
        // The underlying delay stays capped; jitter scales the actual wait to
        // 80%..120% of that cap, and an out-of-range jitter value is clamped.
        let mut capped = ReconnectBackoff::new();
        for _ in 0..12 {
            capped.after_attempt(None, 50);
        }
        assert_eq!(ms(capped.after_attempt(None, 0)), 24000);
        assert_eq!(ms(capped.after_attempt(None, 100)), 36000);
        assert_eq!(ms(capped.after_attempt(None, 1000)), 36000);
    }
    /// A failed renewal keeps the authenticated connection serving only until the
    /// user JWT's expiry; at expiry the serve loop must end with an error that
    /// names the renewal failure.
    #[test]
    fn bus_serve_stops_at_credential_expiry_after_failed_renewal() {
        let exp = 2_000_000_000;
        assert!(expiry_stop(exp, (exp - 1) * 1000, Some("route down")).is_ok());
        assert!(expiry_stop(exp, exp * 1000 - 1, Some("route down")).is_ok());
        let stopped = expiry_stop(exp, exp * 1000, Some("route down")).unwrap_err();
        assert!(
            stopped.starts_with("credential expired") && stopped.contains("route down"),
            "{stopped}"
        );
        assert!(expiry_stop(exp, (exp + 60) * 1000, None).is_err());
    }
    #[cfg(debug_assertions)]
    #[test]
    fn bus_test_hook_accepts_only_loopback_servers() {
        let ok = |url: &str, acct: &str| test_bus::validate(url.to_owned(), acct).is_ok();
        assert!(ok("nats://127.0.0.1:4222", "box_test"));
        assert!(ok("nats://[::1]:4222", "box_test"));
        assert!(!ok("nats://192.0.2.1:4222", "box_test"));
        assert!(!ok("nats://127.0.0.1.example:4222", "box_test"));
        assert!(!ok("nats://localhost:4222", "box_test"));
        assert!(!ok("nats://127.0.0.1:0", "box_test"));
        assert!(!ok("nats://127.0.0.1:4222", "Box_Test"));
    }
    #[test]
    fn bus_credential_fixture_matches_ckbus_handler() {
        let fixture: Value = serde_json::from_str(include_str!("fixtures/issuance.json")).unwrap();
        let mut credential: Credential =
            serde_json::from_value(fixture["credential_reply"]["result"].clone()).unwrap();
        credential.validate().unwrap();
        assert_eq!(credential.acct, "box_test");
        assert_eq!(
            credential.inbox_prefix,
            format!("_INBOX.{}", credential.credential_public)
        );
        let renewal: Renewal =
            serde_json::from_value(fixture["renew_reply"]["result"].clone()).unwrap();
        credential.apply(renewal).unwrap();
        assert_eq!(credential.exp, 2000000900);
        let mut remote = credential.clone();
        remote.server_url = "nats://192.0.2.1:4222".into();
        assert!(remote.validate().is_err());
        let signature = STANDARD
            .decode(
                fixture["nonce_reply"]["result"]["signature_b64"]
                    .as_str()
                    .unwrap(),
            )
            .unwrap();
        assert_eq!(signature.len(), 64);
        assert!(fresh_required("ckbus_credential_revoked"));
        assert!(fresh_required("ckbus_credential_superseded"));
        assert!(!fresh_required("ckbus_generation_not_live"));
    }
    /// A scripted ck-bus for login calls: it answers `ckbus.credential` and
    /// `ckbus.credential_renew` with the fixture's wire shapes and records
    /// every method called. Each scripted renewal advances `exp`, because
    /// `Credential::apply` accepts only a later expiry.
    #[derive(Default)]
    struct ScriptedLogins {
        calls: std::sync::Mutex<Vec<String>>,
    }
    impl ScriptedLogins {
        fn calls(&self) -> Vec<String> {
            self.calls.lock().unwrap().clone()
        }
    }
    impl LoginRoute for ScriptedLogins {
        fn call(
            &self,
            method: &str,
            _params: Value,
        ) -> impl std::future::Future<Output = Result<Value, String>> + Send {
            let mut calls = self.calls.lock().unwrap();
            calls.push(method.to_owned());
            let fixture: Value =
                serde_json::from_str(include_str!("fixtures/issuance.json")).unwrap();
            let reply = match method {
                "ckbus.credential" => Ok(fixture["credential_reply"]["result"].clone()),
                "ckbus.credential_renew" => {
                    let mut renewal = fixture["renew_reply"]["result"].clone();
                    renewal["exp"] = json!(2_000_000_000 + 900 * calls.len());
                    Ok(renewal)
                }
                other => Err(format!("unscripted {other}")),
            };
            std::future::ready(reply)
        }
    }
    /// What a scripted connect returns when the NATS server refuses the login:
    /// the typed error cortexkit-bus-nats maps an Authorization Violation to.
    fn server_refused() -> Result<(), AttemptError> {
        Err(AttemptError::Connect(ConnectError::Nats(BusError::denied(
            "connection",
            "authorization violation",
        ))))
    }
    /// What a scripted connect returns when ck-bus did not sign the nonce.
    fn signing_failed(error: &str) -> Result<(), AttemptError> {
        Err(AttemptError::Connect(ConnectError::Signing(
            error.to_owned(),
        )))
    }

    #[tokio::test]
    async fn bus_credential_timeout_surfaces_in_run_event_reason() {
        struct TimedOutLogin;
        impl LoginRoute for TimedOutLogin {
            async fn call(&self, method: &str, _params: Value) -> Result<Value, String> {
                assert_eq!(method, "ckbus.credential");
                Err(
                    "request outcome unknown: request on channel 1 timed out at its deadline"
                        .into(),
                )
            }
        }
        let mut login = LoginRecovery::default();
        let mut credential = None;
        let result = login
            .prepare(&TimedOutLogin, &mut credential)
            .await
            .map_err(|error| AttemptError::Other(format!("no credential: {error}")));
        let hub = broca_run_events::BrocaRunEvents::default();
        hub.detached("no credential yet");
        let health = health::SharedHealth::default();
        let mut reported = HashSet::new();
        let expected = "no credential: ckbus.credential: request outcome unknown: request on channel 1 timed out at its deadline";
        assert_eq!(
            record_disconnect(&health, &hub, &result, &mut reported).as_deref(),
            Some(expected)
        );
        let snapshot = hub.health();
        assert_eq!(snapshot["source"], "detached");
        assert_eq!(snapshot["reason"], expected);
        let h = health.lock().unwrap();
        assert_eq!(h.last_error.as_deref(), Some(expected));
        assert_eq!(h.room_consumer.reason, expected);
        assert_eq!(h.wake_consumer.reason, expected);
        assert!(credential.is_none());
    }

    #[test]
    fn bus_disconnect_logging_stops_after_the_distinct_reason_cap() {
        let hub = broca_run_events::BrocaRunEvents::default();
        let health = health::SharedHealth::default();
        let mut reported = HashSet::new();
        for n in 0..MAX_REPORTED_BUS_ERRORS {
            let result = Err(AttemptError::Other(format!("timeout on channel {n}")));
            assert!(record_disconnect(&health, &hub, &result, &mut reported).is_some());
        }
        let past = Err(AttemptError::Other("timeout on channel 999".into()));
        assert_eq!(record_disconnect(&health, &hub, &past, &mut reported), None);
        assert_eq!(reported.len(), MAX_REPORTED_BUS_ERRORS);
        // Health still names the latest failure after the log goes quiet.
        assert_eq!(
            health.lock().unwrap().last_error.as_deref(),
            Some("timeout on channel 999")
        );
    }

    #[test]
    fn bus_disconnect_reports_each_distinct_failure_once() {
        let hub = broca_run_events::BrocaRunEvents::default();
        let health = health::SharedHealth::default();
        let mut reported = HashSet::new();
        for reason in ["ckbus_not_ready", "ckbus_credential_revoked"] {
            let result = Err(AttemptError::Other(reason.into()));
            assert_eq!(
                record_disconnect(&health, &hub, &result, &mut reported).as_deref(),
                Some(reason)
            );
            assert_eq!(
                record_disconnect(&health, &hub, &result, &mut reported),
                None
            );
        }
        assert_eq!(
            record_disconnect(&health, &hub, &Ok(()), &mut reported),
            None
        );
        assert_eq!(
            record_disconnect(
                &health,
                &hub,
                &Err(AttemptError::Other("ckbus_not_ready".into())),
                &mut reported
            ),
            None
        );
    }

    /// The server refuses the login, and refuses the renewed JWT too: core
    /// renews exactly once and then requests exactly one new login.
    #[tokio::test]
    async fn bus_login_server_refusal_renews_once_then_requests_a_new_login() {
        let route = ScriptedLogins::default();
        let mut login = LoginRecovery::default();
        let mut credential = None;
        let refused = server_refused();
        // Health and logs keep the text the untyped error used to carry.
        assert_eq!(
            refused.as_ref().unwrap_err().to_string(),
            "not connected: denied for subject connection: authorization violation"
        );
        login.prepare(&route, &mut credential).await.unwrap();
        assert_eq!(route.calls(), ["ckbus.credential"]);

        login.after_attempt(&refused, false, &mut credential);
        login.prepare(&route, &mut credential).await.unwrap();
        assert_eq!(
            route.calls(),
            ["ckbus.credential", "ckbus.credential_renew"]
        );
        assert_eq!(credential.as_ref().unwrap().jwt, "fixture.renewed.public");

        login.after_attempt(&refused, false, &mut credential);
        login.prepare(&route, &mut credential).await.unwrap();
        assert_eq!(
            route.calls(),
            [
                "ckbus.credential",
                "ckbus.credential_renew",
                "ckbus.credential"
            ]
        );
        assert_eq!(credential.as_ref().unwrap().jwt, "fixture.jwt.public");
    }
    /// One server refusal fixed by a renewal never requests a new login, and
    /// after the renewed login connects, a later refusal renews again.
    #[tokio::test]
    async fn bus_login_single_server_refusal_then_success_keeps_the_login() {
        let route = ScriptedLogins::default();
        let mut login = LoginRecovery::default();
        let mut credential = None;
        login.prepare(&route, &mut credential).await.unwrap();
        login.after_attempt(&server_refused(), false, &mut credential);
        login.prepare(&route, &mut credential).await.unwrap();
        // The renewed JWT connects and serves until the link drops.
        login.after_attempt(
            &Err(AttemptError::Other("bus disconnected".to_owned())),
            true,
            &mut credential,
        );
        login.prepare(&route, &mut credential).await.unwrap();
        assert_eq!(
            route.calls(),
            ["ckbus.credential", "ckbus.credential_renew"]
        );
        login.after_attempt(&server_refused(), false, &mut credential);
        login.prepare(&route, &mut credential).await.unwrap();
        assert_eq!(
            route.calls(),
            [
                "ckbus.credential",
                "ckbus.credential_renew",
                "ckbus.credential_renew"
            ]
        );
    }
    /// Transient ck-bus failures and NATS failures other than a refusal keep
    /// the login for the backoff retry; revoked and superseded request a new
    /// login. A ck-bus signing error whose text mentions authorization is not
    /// a server refusal.
    #[tokio::test]
    async fn bus_login_transient_failures_keep_and_revocations_replace_the_login() {
        let route = ScriptedLogins::default();
        let mut login = LoginRecovery::default();
        let mut credential = None;
        login.prepare(&route, &mut credential).await.unwrap();
        for transient in [
            signing_failed("ckbus_not_ready"),
            signing_failed("ckbus_spawn_snapshot_unavailable"),
            signing_failed("ckbus_signing_failed: authorization violation"),
            Err(AttemptError::Connect(ConnectError::Nats(
                BusError::unavailable("timed out"),
            ))),
            Err(AttemptError::Other("no credential: ckbus_not_ready".into())),
        ] {
            login.after_attempt(&transient, false, &mut credential);
            login.prepare(&route, &mut credential).await.unwrap();
        }
        assert_eq!(route.calls(), ["ckbus.credential"]);
        for revoked in [
            signing_failed("ckbus_credential_revoked"),
            Err(AttemptError::Other(
                "no credential: ckbus_credential_superseded".into(),
            )),
        ] {
            login.after_attempt(&revoked, false, &mut credential);
            login.prepare(&route, &mut credential).await.unwrap();
        }
        assert_eq!(
            route.calls(),
            ["ckbus.credential", "ckbus.credential", "ckbus.credential"]
        );
    }
}

#[cfg(test)]
mod live_probe {
    use super::*;
    /// Inspect ck-bus's pre-created ROOM consumer m_prefrontal, and verify that
    /// m_basal cannot be bound on ROOM. Never publish, pull or acknowledge live messages.
    #[tokio::test]
    async fn bus_live_room_module_binding_is_delivery_authority_only() {
        let path = std::env::var_os("CK_BUS_LIVE_CONNECTION")
            .map(PathBuf::from)
            .unwrap_or_else(|| {
                PathBuf::from(std::env::var_os("HOME").unwrap_or_default())
                    .join(".local/share/cortexkit/run/subc-connection.json")
            });
        let daemon = match tokio::time::timeout(
            Duration::from_secs(3),
            SubcConsumer::connect(&path, ConsumerOptions::default()),
        )
        .await
        {
            Ok(Ok(daemon)) => daemon,
            _ => {
                eprintln!("bus_live_room_module_binding_is_delivery_authority_only: skipped: live-daemon-unreachable");
                return;
            }
        };
        drop(daemon);
        if !matches!(subc_client_rs::launch_nonce(), Ok(Some(_))) {
            eprintln!("bus_live_room_module_binding_is_delivery_authority_only: daemon reachable; skipped: reserved-prefrontal-identity-unavailable (test process has no cached launch nonce; no credential requested)");
            return;
        }
        let route = Arc::new(CredentialRoute::connect(path).await.unwrap());
        let credential = issue_login(&*route)
            .await
            .expect("delivery-authority credential via reserved:prefrontal");
        let bus = connect(route, credential)
            .await
            .expect("authenticated local listener");
        let stream = bus.account.streams().room.clone();
        let own = bus
            .bind(&stream, DurableOwner::Module(prefrontal_core::MODULE_ID))
            .await;
        assert!(
            own.is_ok(),
            "m_prefrontal ROOM bind: {}",
            own.err().map(|e| e.to_string()).unwrap_or_default()
        );
        let foreign = bus.bind(&stream, DurableOwner::Module("basal")).await;
        assert!(
            foreign.as_ref().is_err_and(|e| e.starts_with("denied")),
            "m_basal ROOM bind must be denied, not absent or unavailable: {}",
            foreign
                .as_ref()
                .err()
                .map(String::as_str)
                .unwrap_or("unexpected success")
        );
        eprintln!("bus_live_room_module_binding_is_delivery_authority_only: {stream}: m_prefrontal bind passed; m_basal bind refused: {}",foreign.err().unwrap());
    }
}
