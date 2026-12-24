//! Remembers that an optional peer module is not registered on this daemon.
//!
//! Several consumers in this process call modules a host may not run at all
//! (entorhinal, plexus). The subc client cannot tell "not
//! registered" from "down": a route.open the daemon refuses as
//! `unknown_module` is retried in place until the call deadline and then
//! reported as a transport failure. Without memory, every call to a module the
//! host does not have costs a fresh connection plus about 1.5 s of refused
//! opens, and the caller can only say "unreachable".
//!
//! After a call fails without an answer from the module, the daemon's module
//! catalog decides. Only a catalog that answers without the module means
//! absent; a catalog call that fails, times out or cannot be decoded is not
//! absence, and the caller's ordinary failure handling applies. An absent
//! verdict is remembered for [`PEER_ABSENT_VERDICT_TTL`], and while it holds
//! calls to that module are skipped entirely: no connection, no route.open.
//! When the verdict expires, the next call asks the catalog again before
//! contacting the module, so a module that is still absent costs one catalog
//! call instead of the retries. Any answer from the module, and any catalog
//! answer that lists it, clears the verdict at once.
//!
//! Absence is logged once when it is first seen and once more when the module
//! answers again, never per call.

use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use subc_client_rs::{CallError, CallOptions, ConsumerOptions};
use subc_protocol::{BindIdentity, RouteTarget};
use tokio::sync::Mutex as AsyncMutex;
use tokio::time::Instant;

use crate::catalog_follower::CatalogConsumer;

/// How long a catalog answer saying a module is not registered is trusted
/// before the catalog is asked again.
///
/// This is the bound on how late a module deployed after the verdict is
/// noticed: the first call after expiry asks the catalog, and a catalog that
/// lists the module clears the verdict so that call goes through. Asking again
/// costs one catalog call, never the route.open retries, so the value only
/// trades discovery latency against catalog traffic. Two minutes keeps that
/// latency below the five-minute external-events poll, so a newly deployed
/// plexus is used on its next poll. The earlier five-second value expired
/// between most plugin binds, so each bind re-paid the retries.
pub const PEER_ABSENT_VERDICT_TTL: Duration = Duration::from_secs(120);

/// Longest wait for the daemon's catalog answer. A catalog that does not
/// answer in time is not evidence of absence.
pub const PEER_CATALOG_TIMEOUT: Duration = Duration::from_secs(3);

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Receives operator-facing log lines (stderr in production).
pub type PeerLogSink = Arc<dyn Fn(&str) + Send + Sync>;

/// The daemon's module catalog, read for one module.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CatalogAnswer {
    Registered,
    NotRegistered,
}

/// What is currently believed about a module's registration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PeerVerdict {
    /// No catalog has said the module is missing, or the module has answered
    /// since: call it.
    Unknown,
    /// A catalog said the module is not registered, within the TTL: skip it.
    Absent,
    /// A catalog said the module is not registered, but longer ago than the
    /// TTL: ask the catalog again before calling it.
    Stale,
}

#[derive(Default)]
struct PresenceState {
    /// When the daemon catalog last said the module is not registered.
    absent_verdict_at: Option<Instant>,
    /// The absent line was logged and the module has not answered since, so
    /// the next answer logs the returned line and a repeat absence stays quiet.
    absent_announced: bool,
}

/// The absent verdict for one module, with its once-per-transition logging.
pub struct PeerPresence {
    module_id: &'static str,
    absent_line: String,
    returned_line: String,
    log: PeerLogSink,
    state: Mutex<PresenceState>,
}

impl PeerPresence {
    /// A verdict holder with caller-chosen log lines.
    pub fn new(
        module_id: &'static str,
        absent_line: impl Into<String>,
        returned_line: impl Into<String>,
        log: PeerLogSink,
    ) -> Self {
        Self {
            module_id,
            absent_line: absent_line.into(),
            returned_line: returned_line.into(),
            log,
            state: Mutex::new(PresenceState::default()),
        }
    }

    /// A verdict holder whose log lines name the module and what is skipped
    /// while it is missing.
    pub fn for_module(module_id: &'static str, skipped: &str, log: PeerLogSink) -> Self {
        Self::new(
            module_id,
            format!(
                "[{PREFRONTAL_MODULE_ID}] {module_id} is not registered on this daemon; {skipped} until it is"
            ),
            format!("[{PREFRONTAL_MODULE_ID}] {module_id} answered again; calls to it resume"),
            log,
        )
    }

    pub fn module_id(&self) -> &'static str {
        self.module_id
    }

    fn state(&self) -> std::sync::MutexGuard<'_, PresenceState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub fn verdict(&self) -> PeerVerdict {
        match self.state().absent_verdict_at {
            None => PeerVerdict::Unknown,
            Some(at) if at.elapsed() < PEER_ABSENT_VERDICT_TTL => PeerVerdict::Absent,
            Some(_) => PeerVerdict::Stale,
        }
    }

    /// Record that the module answered a request: the verdict is cleared, and
    /// if its absence had been logged the matching returned line is written.
    pub fn note_answered(&self) {
        let returned = {
            let mut state = self.state();
            state.absent_verdict_at = None;
            std::mem::take(&mut state.absent_announced)
        };
        if returned {
            (self.log)(&self.returned_line);
        }
    }

    /// Record a positive answer that the module is not registered. The
    /// operator line is written when the module goes missing, not per call.
    pub fn note_absent(&self) {
        let first = {
            let mut state = self.state();
            state.absent_verdict_at = Some(Instant::now());
            !std::mem::replace(&mut state.absent_announced, true)
        };
        if first {
            (self.log)(&self.absent_line);
        }
    }

    /// Apply the daemon catalog's answer and report whether the module is now
    /// known to be absent. Only an answer without the module counts; a
    /// failed catalog call leaves the verdict as it was and reports false, so
    /// the caller keeps its ordinary failure handling. A catalog that lists
    /// the module clears the verdict; the returned line waits for the module
    /// itself to answer.
    pub fn record_catalog_answer(&self, answer: Result<CatalogAnswer, String>) -> bool {
        match answer {
            Ok(CatalogAnswer::NotRegistered) => {
                self.note_absent();
                true
            }
            Ok(CatalogAnswer::Registered) => {
                self.state().absent_verdict_at = None;
                false
            }
            Err(_) => false,
        }
    }
}

/// A failed call to a peer module, reduced to the two shapes callers decide on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PeerLinkError {
    /// The module answered with an error frame carrying this code, so it is
    /// registered and reachable.
    Module { code: String, message: String },
    /// No answer came back from the module: the route could not be opened,
    /// the connection dropped, or the outcome is unknown.
    Transport(String),
}

/// Why a gated call to a peer did not return a reply.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PeerCallFailure {
    /// The daemon's catalog says the module is not registered here. Nothing
    /// was sent, or the send failed and the catalog then said so.
    NotConfigured,
    Link(PeerLinkError),
}

/// What a consumer of an optional peer reports to its callers when a call does
/// not succeed. Callers treat `NotConfigured` as the host's shape, not as a
/// fault: the module is absent from this daemon's catalog, and its absence
/// has already been logged once.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PeerCallError {
    NotConfigured { module_id: &'static str },
    Failed(String),
}

impl std::fmt::Display for PeerCallError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotConfigured { module_id } => {
                write!(f, "{module_id} is not registered on this daemon")
            }
            Self::Failed(message) => f.write_str(message),
        }
    }
}

impl From<String> for PeerCallError {
    fn from(message: String) -> Self {
        Self::Failed(message)
    }
}

/// One live connection to the daemon, carrying requests to one module. The
/// gate owns every decision; an implementation only moves bytes, so tests can
/// drive the real gate with scripted daemon answers.
pub trait PeerLink: Send + Sync {
    /// Send one request body to the module.
    fn call(&self, body: Vec<u8>) -> BoxFuture<'_, Result<Vec<u8>, PeerLinkError>>;
    /// Ask the daemon whether the module is in its catalog.
    fn in_catalog(&self) -> BoxFuture<'_, Result<CatalogAnswer, String>>;
}

/// Opens a [`PeerLink`].
pub trait PeerDialer: Send + Sync {
    fn dial(&self) -> BoxFuture<'_, Result<Arc<dyn PeerLink>, String>>;
}

/// Longest a caller waits for a lazily opened daemon connection, counting both
/// the wait behind another caller's dial and its own dial. Opening a subc
/// connection is a TCP connect, which has no bound of its own, followed by a
/// handshake the client bounds at two seconds. Three seconds is the request
/// bound the lazy consumers already use, so a dial never costs more than one
/// request would.
pub const LAZY_DIAL_TIMEOUT: Duration = Duration::from_secs(3);

/// A connection handed out by [`LazyClient::get`], tagged with the dial that
/// opened it so a failure on it can only discard that connection.
pub struct ClientLease<T: ?Sized> {
    client: Arc<T>,
    generation: u64,
}

impl<T: ?Sized> Clone for ClientLease<T> {
    fn clone(&self) -> Self {
        Self {
            client: Arc::clone(&self.client),
            generation: self.generation,
        }
    }
}

impl<T: ?Sized> ClientLease<T> {
    /// The number of the dial that opened this connection. Distinct for every
    /// connection a [`LazyClient`] opens, so callers can keep per-connection
    /// facts and drop them when a newer connection replaces this one.
    pub fn generation(&self) -> u64 {
        self.generation
    }
}

impl<T: ?Sized> std::ops::Deref for ClientLease<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.client
    }
}

/// One daemon connection, opened on first use and shared by every caller.
///
/// Every lazy consumer in this process (optional peers, the projects registry,
/// routing) holds its connection here, so the rules live in one place:
/// - Concurrent callers that find no connection queue behind one dial. When
///   it succeeds they all reuse its connection, so a second connection is
///   never opened and then overwritten; when it fails, the next caller in the
///   queue dials again.
/// - Every dial is bounded by [`LAZY_DIAL_TIMEOUT`].
/// - [`LazyClient::discard`] drops only the connection the failed request
///   used. A newer connection opened by another caller in the meantime stays.
///
/// Callers discard only after a transport failure: no answer came back. A
/// refusal or an error reply from the module came over a working connection,
/// and dropping it would only cost the next caller a fresh dial.
pub struct LazyClient<T: ?Sized> {
    /// The cached connection. A plain mutex, never held across an await, so
    /// reading or discarding it never waits for a dial in progress.
    current: Mutex<Option<ClientLease<T>>>,
    /// Held for the whole of a dial so concurrent callers queue behind one
    /// dial instead of opening their own. Counts the dials made so far, which
    /// numbers each connection.
    dialing: AsyncMutex<u64>,
}

impl<T: ?Sized> Default for LazyClient<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: ?Sized> LazyClient<T> {
    pub fn new() -> Self {
        Self {
            current: Mutex::new(None),
            dialing: AsyncMutex::new(0),
        }
    }

    fn cached(&self) -> Option<ClientLease<T>> {
        self.current
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// The cached connection, or a new one from `dial` when there is none.
    /// Fails when the dial fails or when no connection is available within
    /// [`LAZY_DIAL_TIMEOUT`].
    pub async fn get<F, Fut>(&self, dial: F) -> Result<ClientLease<T>, String>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<Arc<T>, String>>,
    {
        if let Some(lease) = self.cached() {
            return Ok(lease);
        }
        let opened = tokio::time::timeout(LAZY_DIAL_TIMEOUT, async {
            let mut dials = self.dialing.lock().await;
            // Whoever held the dial lock before this caller may have just
            // stored a connection; use it rather than dialing a second one.
            if let Some(lease) = self.cached() {
                return Ok(lease);
            }
            let client = dial().await?;
            *dials += 1;
            let lease = ClientLease {
                client,
                generation: *dials,
            };
            *self
                .current
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(lease.clone());
            Ok(lease)
        })
        .await;
        opened.unwrap_or_else(|_| {
            Err(format!(
                "daemon connection not opened within {} ms",
                LAZY_DIAL_TIMEOUT.as_millis()
            ))
        })
    }

    /// Drop `lease`'s connection after a transport failure on it, so the next
    /// caller dials again. Returns false, and keeps the cached connection,
    /// when that is a newer one than the lease.
    pub fn discard(&self, lease: &ClientLease<T>) -> bool {
        let mut current = self
            .current
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if current
            .as_ref()
            .is_some_and(|held| held.generation == lease.generation)
        {
            *current = None;
            true
        } else {
            false
        }
    }
}

/// A lazily connected consumer of one optional peer module, gated on the
/// module's absent verdict.
pub struct LazyPeer {
    dialer: Arc<dyn PeerDialer>,
    link: LazyClient<dyn PeerLink>,
    presence: PeerPresence,
}

impl LazyPeer {
    pub fn new(dialer: Arc<dyn PeerDialer>, presence: PeerPresence) -> Self {
        Self {
            dialer,
            link: LazyClient::new(),
            presence,
        }
    }

    pub fn presence(&self) -> &PeerPresence {
        &self.presence
    }

    async fn link(&self) -> Result<ClientLease<dyn PeerLink>, PeerCallFailure> {
        self.link
            .get(|| self.dialer.dial())
            .await
            .map_err(|error| PeerCallFailure::Link(PeerLinkError::Transport(error)))
    }

    async fn catalog(link: &dyn PeerLink) -> Result<CatalogAnswer, String> {
        tokio::time::timeout(PEER_CATALOG_TIMEOUT, link.in_catalog())
            .await
            .unwrap_or_else(|_| Err("catalog answer timed out".to_string()))
    }

    /// Send one request, unless the module is known to be absent.
    ///
    /// A transport failure asks the catalog whether the module is registered;
    /// a module error frame does not, because the module had to be registered
    /// to send it. The cached connection is dropped after a transport failure
    /// so the next call reconnects; an error frame came over a working
    /// connection, which is kept.
    pub async fn call(&self, body: Vec<u8>) -> Result<Vec<u8>, PeerCallFailure> {
        match self.presence.verdict() {
            PeerVerdict::Absent => return Err(PeerCallFailure::NotConfigured),
            PeerVerdict::Stale => {
                let link = self.link().await?;
                if self
                    .presence
                    .record_catalog_answer(Self::catalog(&*link).await)
                {
                    return Err(PeerCallFailure::NotConfigured);
                }
            }
            PeerVerdict::Unknown => {}
        }
        let link = self.link().await?;
        match link.call(body).await {
            Ok(reply) => {
                self.presence.note_answered();
                Ok(reply)
            }
            Err(PeerLinkError::Transport(error)) => {
                let absent = self
                    .presence
                    .record_catalog_answer(Self::catalog(&*link).await);
                self.link.discard(&link);
                if absent {
                    Err(PeerCallFailure::NotConfigured)
                } else {
                    Err(PeerCallFailure::Link(PeerLinkError::Transport(error)))
                }
            }
            Err(module_error) => Err(PeerCallFailure::Link(module_error)),
        }
    }
}

/// A [`PeerLink`] over a subc daemon connection.
pub struct SubcPeerLink {
    consumer: CatalogConsumer,
    module_id: &'static str,
    target: RouteTarget,
    identity: BindIdentity,
    options: CallOptions,
}

impl SubcPeerLink {
    /// Connect to the daemon for calls to `target`. Connecting reaches the
    /// daemon only; no route to the module is opened until a call.
    pub async fn connect(
        connection_file: &Path,
        module_id: &'static str,
        target: RouteTarget,
        identity: BindIdentity,
        options: CallOptions,
    ) -> Result<Self, String> {
        let consumer = CatalogConsumer::connect(connection_file, ConsumerOptions::default())
            .await
            .map_err(|error| format!("connect {module_id} consumer: {error}"))?;
        Ok(Self {
            consumer,
            module_id,
            target,
            identity,
            options,
        })
    }
}

impl PeerLink for SubcPeerLink {
    fn call(&self, body: Vec<u8>) -> BoxFuture<'_, Result<Vec<u8>, PeerLinkError>> {
        Box::pin(async move {
            crate::route_open::call(
                &self.consumer,
                self.target.clone(),
                self.identity.clone(),
                body,
                self.options.clone(),
            )
            .await
            .map_err(|error| match error {
                CallError::Module(body) => PeerLinkError::Module {
                    code: body.code,
                    message: body.message,
                },
                other => PeerLinkError::Transport(other.to_string()),
            })
        })
    }

    fn in_catalog(&self) -> BoxFuture<'_, Result<CatalogAnswer, String>> {
        Box::pin(async move {
            let catalog = self
                .consumer
                .catalog_for(self.module_id, "")
                .await
                .map_err(|error| error.to_string())?;
            // Any entry counts, ready or not: a module that is warming or
            // reloading is registered, and calls to it must keep retrying.
            Ok(
                if catalog
                    .modules
                    .iter()
                    .any(|module| module.module_id == self.module_id)
                {
                    CatalogAnswer::Registered
                } else {
                    CatalogAnswer::NotRegistered
                },
            )
        })
    }
}

/// Dials a [`SubcPeerLink`] through a caller-supplied connect step, so each
/// consumer keeps its own identity and launch-nonce rules.
pub struct SubcPeerDialer {
    connection_file: PathBuf,
    project_root: PathBuf,
    connect: SubcPeerConnect,
}

/// Opens the daemon connection for one consumer, given the connection file
/// and the harness/session labels the caller uses for its bind identity.
pub type SubcPeerConnect =
    for<'a> fn(&'a Path, &'a Path) -> BoxFuture<'a, Result<SubcPeerLink, String>>;

impl SubcPeerDialer {
    pub fn new(connection_file: PathBuf, project_root: PathBuf, connect: SubcPeerConnect) -> Self {
        Self {
            connection_file,
            project_root,
            connect,
        }
    }
}

impl PeerDialer for SubcPeerDialer {
    fn dial(&self) -> BoxFuture<'_, Result<Arc<dyn PeerLink>, String>> {
        Box::pin(async move {
            let link = (self.connect)(&self.connection_file, &self.project_root).await?;
            Ok(Arc::new(link) as Arc<dyn PeerLink>)
        })
    }
}

#[cfg(test)]
pub mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use super::*;

    /// A daemon whose answers come from the test. `calls` counts requests
    /// that reached the link, each of which is a route.open in production.
    pub struct ScriptedPeer {
        pub reply: Mutex<Result<Vec<u8>, PeerLinkError>>,
        pub catalog: Mutex<Result<CatalogAnswer, String>>,
        pub calls: AtomicU64,
        pub catalog_calls: AtomicU64,
        pub dials: AtomicU64,
    }

    impl ScriptedPeer {
        pub fn new(
            reply: Result<Vec<u8>, PeerLinkError>,
            catalog: Result<CatalogAnswer, String>,
        ) -> Arc<Self> {
            Arc::new(Self {
                reply: Mutex::new(reply),
                catalog: Mutex::new(catalog),
                calls: AtomicU64::new(0),
                catalog_calls: AtomicU64::new(0),
                dials: AtomicU64::new(0),
            })
        }
    }

    impl PeerLink for ScriptedPeer {
        fn call(&self, _body: Vec<u8>) -> BoxFuture<'_, Result<Vec<u8>, PeerLinkError>> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            let reply = self.reply.lock().unwrap().clone();
            Box::pin(async move { reply })
        }

        fn in_catalog(&self) -> BoxFuture<'_, Result<CatalogAnswer, String>> {
            self.catalog_calls.fetch_add(1, Ordering::Relaxed);
            let answer = self.catalog.lock().unwrap().clone();
            Box::pin(async move { answer })
        }
    }

    pub struct ScriptedPeerDialer(pub Arc<ScriptedPeer>);

    impl PeerDialer for ScriptedPeerDialer {
        fn dial(&self) -> BoxFuture<'_, Result<Arc<dyn PeerLink>, String>> {
            self.0.dials.fetch_add(1, Ordering::Relaxed);
            let link = Arc::clone(&self.0) as Arc<dyn PeerLink>;
            Box::pin(async move { Ok(link) })
        }
    }

    fn refused() -> PeerLinkError {
        PeerLinkError::Transport("route.open failed: unknown_module".to_string())
    }

    fn scripted_gate(peer: &Arc<ScriptedPeer>) -> (LazyPeer, Arc<Mutex<Vec<String>>>) {
        let lines = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::clone(&lines);
        let presence = PeerPresence::for_module(
            "scripted",
            "scripted calls are skipped",
            Arc::new(move |line: &str| sink.lock().unwrap().push(line.to_string())),
        );
        (
            LazyPeer::new(Arc::new(ScriptedPeerDialer(Arc::clone(peer))), presence),
            lines,
        )
    }

    /// Absence is only ever the catalog's positive answer. A transport
    /// failure alone, a catalog that lists the module, and a catalog that
    /// cannot answer all leave the call an ordinary failure, and the next
    /// call still reaches the module.
    #[tokio::test(start_paused = true)]
    async fn only_a_catalog_without_the_module_is_absence() {
        for catalog in [
            Ok(CatalogAnswer::Registered),
            Err("catalog.list failed".to_string()),
        ] {
            let peer = ScriptedPeer::new(Err(refused()), catalog);
            let (gate, lines) = scripted_gate(&peer);
            for _ in 0..2 {
                assert_eq!(
                    gate.call(Vec::new()).await,
                    Err(PeerCallFailure::Link(refused()))
                );
            }
            assert_eq!(gate.presence().verdict(), PeerVerdict::Unknown);
            assert_eq!(peer.calls.load(Ordering::Relaxed), 2);
            assert!(lines.lock().unwrap().is_empty());
        }

        let peer = ScriptedPeer::new(Err(refused()), Ok(CatalogAnswer::NotRegistered));
        let (gate, lines) = scripted_gate(&peer);
        assert_eq!(
            gate.call(Vec::new()).await,
            Err(PeerCallFailure::NotConfigured)
        );
        assert_eq!(gate.presence().verdict(), PeerVerdict::Absent);
        assert_eq!(lines.lock().unwrap().len(), 1);

        // An error frame means the module is registered: no catalog call.
        let module_error = PeerLinkError::Module {
            code: "handler_failed".to_string(),
            message: String::new(),
        };
        let peer = ScriptedPeer::new(Err(module_error.clone()), Ok(CatalogAnswer::NotRegistered));
        let (gate, _lines) = scripted_gate(&peer);
        assert_eq!(
            gate.call(Vec::new()).await,
            Err(PeerCallFailure::Link(module_error))
        );
        assert_eq!(peer.catalog_calls.load(Ordering::Relaxed), 0);
        assert_eq!(gate.presence().verdict(), PeerVerdict::Unknown);
    }

    /// One catalog call, then nothing reaches the module or the daemon for
    /// the whole TTL; the absence is logged once.
    #[tokio::test(start_paused = true)]
    async fn an_absent_verdict_skips_every_call_for_the_ttl() {
        let peer = ScriptedPeer::new(Err(refused()), Ok(CatalogAnswer::NotRegistered));
        let (gate, lines) = scripted_gate(&peer);
        assert_eq!(
            gate.call(Vec::new()).await,
            Err(PeerCallFailure::NotConfigured)
        );
        let dials_after_verdict = peer.dials.load(Ordering::Relaxed);
        for _ in 0..10 {
            tokio::time::advance(PEER_ABSENT_VERDICT_TTL / 11).await;
            assert_eq!(
                gate.call(Vec::new()).await,
                Err(PeerCallFailure::NotConfigured)
            );
        }
        assert_eq!(peer.calls.load(Ordering::Relaxed), 1);
        assert_eq!(peer.catalog_calls.load(Ordering::Relaxed), 1);
        assert_eq!(peer.dials.load(Ordering::Relaxed), dials_after_verdict);
        assert_eq!(lines.lock().unwrap().len(), 1);

        // Past the TTL a still-absent module costs one catalog call and no
        // request, and the repeat absence stays quiet.
        tokio::time::advance(PEER_ABSENT_VERDICT_TTL).await;
        assert_eq!(
            gate.call(Vec::new()).await,
            Err(PeerCallFailure::NotConfigured)
        );
        assert_eq!(peer.calls.load(Ordering::Relaxed), 1);
        assert_eq!(peer.catalog_calls.load(Ordering::Relaxed), 2);
        assert_eq!(lines.lock().unwrap().len(), 1);
    }

    /// A module deployed after the verdict is used by the first call after
    /// the TTL, and says so once.
    #[tokio::test(start_paused = true)]
    async fn a_module_registered_later_is_used_within_the_ttl() {
        let peer = ScriptedPeer::new(Err(refused()), Ok(CatalogAnswer::NotRegistered));
        let (gate, lines) = scripted_gate(&peer);
        assert_eq!(
            gate.call(Vec::new()).await,
            Err(PeerCallFailure::NotConfigured)
        );

        *peer.reply.lock().unwrap() = Ok(b"{}".to_vec());
        *peer.catalog.lock().unwrap() = Ok(CatalogAnswer::Registered);
        tokio::time::advance(PEER_ABSENT_VERDICT_TTL).await;
        assert_eq!(gate.call(Vec::new()).await, Ok(b"{}".to_vec()));
        assert_eq!(gate.presence().verdict(), PeerVerdict::Unknown);
        let lines = lines.lock().unwrap();
        assert_eq!(lines.len(), 2);
        assert!(lines[1].contains("answered again"), "{lines:?}");
    }

    async fn counted_dial(dials: &AtomicU64) -> Result<Arc<u64>, String> {
        let number = dials.fetch_add(1, Ordering::Relaxed) + 1;
        // A dial is a daemon round trip; callers arriving meanwhile must wait
        // for it rather than open their own.
        tokio::time::sleep(Duration::from_millis(100)).await;
        Ok(Arc::new(number))
    }

    /// Callers that find no connection at the same time share one dial and
    /// one connection.
    #[tokio::test(start_paused = true)]
    async fn concurrent_callers_share_one_dial() {
        let client = LazyClient::<u64>::new();
        let dials = AtomicU64::new(0);
        let (first, second) = tokio::join!(
            client.get(|| counted_dial(&dials)),
            client.get(|| counted_dial(&dials))
        );
        assert_eq!(dials.load(Ordering::Relaxed), 1);
        assert_eq!((*first.unwrap(), *second.unwrap()), (1, 1));
    }

    /// A transport failure discovered late on an old connection does not drop
    /// the newer connection another caller already opened.
    #[tokio::test(start_paused = true)]
    async fn a_failure_on_an_old_connection_keeps_the_newer_one() {
        let client = LazyClient::<u64>::new();
        let dials = AtomicU64::new(0);
        let first_caller = client.get(|| counted_dial(&dials)).await.unwrap();
        let second_caller = client.get(|| counted_dial(&dials)).await.unwrap();
        assert!(client.discard(&first_caller));
        let newer = client.get(|| counted_dial(&dials)).await.unwrap();
        assert_eq!(*newer, 2);
        assert!(!client.discard(&second_caller));
        let reused = client.get(|| counted_dial(&dials)).await.unwrap();
        assert_eq!(*reused, 2);
        assert_eq!(dials.load(Ordering::Relaxed), 2);
    }

    /// A dial that never completes fails after the dial bound, and the next
    /// caller dials afresh.
    #[tokio::test(start_paused = true)]
    async fn a_dial_that_never_completes_fails_at_the_bound() {
        let client = LazyClient::<u64>::new();
        let started = Instant::now();
        let error = client
            .get(std::future::pending::<Result<Arc<u64>, String>>)
            .await
            .err()
            .expect("a hung dial must fail");
        assert_eq!(started.elapsed(), LAZY_DIAL_TIMEOUT);
        assert!(error.contains("not opened within"), "{error}");
        let dials = AtomicU64::new(0);
        assert_eq!(*client.get(|| counted_dial(&dials)).await.unwrap(), 1);
    }

    /// Any answer from the module, and a catalog answer listing it, clear the
    /// verdict at once rather than at expiry.
    #[test]
    fn an_answer_or_a_listing_clears_the_verdict_immediately() {
        let lines = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::clone(&lines);
        let presence = PeerPresence::for_module(
            "scripted",
            "scripted calls are skipped",
            Arc::new(move |line: &str| sink.lock().unwrap().push(line.to_string())),
        );
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        runtime.block_on(async {
            presence.note_absent();
            assert_eq!(presence.verdict(), PeerVerdict::Absent);
            presence.note_answered();
            assert_eq!(presence.verdict(), PeerVerdict::Unknown);

            presence.note_absent();
            assert!(!presence.record_catalog_answer(Ok(CatalogAnswer::Registered)));
            assert_eq!(presence.verdict(), PeerVerdict::Unknown);

            // A failed catalog call is not evidence either way.
            presence.note_absent();
            assert!(!presence.record_catalog_answer(Err("timed out".to_string())));
            assert_eq!(presence.verdict(), PeerVerdict::Absent);
        });
        // absent, returned, absent again (after the answer), no more.
        assert_eq!(lines.lock().unwrap().len(), 3);
    }
}
