//! Session attribution through Entorhinal. A head is admitted only after
//! a known unclaimed or locally held ownership verdict; unknown or foreign
//! claims stop registration before the local head residence is recorded.

use cortexkit_agent_identity::{
    AgentWhereParams, AgentWhereReply, Outcome, Presence, Request, WhereStatus,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::path::Path;
use std::sync::Arc;
use std::{
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};
use subc_client_rs::{CallError, CallOptions};
use subc_protocol::{BindIdentity, ErrorBody, RouteTarget};

pub const REGISTER: &str = "agent.register_session";
pub const WHERE: &str = "agent.where";
pub(crate) const WHERE_MANY: &str = "agent.where_many";
pub const END: &str = "agent.end_session";
pub const SET_NETWORK: &str = "agent.set_session_network";

/// The module that owns Entorhinal's agent-session operations.
pub const ENTORHINAL_MODULE_ID: &str = "entorhinal";

/// The runner module hosting a session of `harness`, named in Entorhinal as
/// `runner` so a reader can fetch the session from that module. Only Broca's
/// own harness implies its runner. Every other harness can run on more than
/// one runner, so its registration takes the runner from the head's
/// runner-head binding, or at creation from the daemon catalog.
pub fn hosting_runner(harness: &str) -> Option<&'static str> {
    match harness {
        "broca" => Some("broca"),
        _ => None,
    }
}

/// The session string registered with Entorhinal and reported to usage readers.
/// Broca uses its bind label; native harnesses retain the runner's session id.
pub fn registered_session_id(runner: &str, raw_session: &str) -> String {
    match runner {
        "broca" => {
            crate::llm_runner_consumer::bind_identity(std::path::Path::new("/"), raw_session)
                .session
        }
        _ => raw_session.to_owned(),
    }
}

/// Whether a session's agent can reach the network, as Entorhinal records it.
/// The Alfonso apps read it to decide whether links and pages the session
/// produced may themselves use the network.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Network {
    /// At least one of the session's known tools carries a capability tag
    /// that reaches the network.
    Yes,
    /// None of the session's known tools carries such a tag.
    No,
    /// Core cannot tell: it knows neither a plan nor declared tools for the
    /// session.
    Unknown,
}

/// Capability tags of tools that reach the network: shell or command
/// execution, web search, browser use and computer use. A tag also matches
/// when a provider namespaces it (`plexus:web.search/v1`). No tool in the
/// catalogs core composes today carries a fetch capability tag; when one is
/// introduced, add its tag to this list.
pub const NETWORK_CAPABILITIES: &[&str] = &[
    "shell.exec/v1",
    "web.search/v1",
    "browser.use/v1",
    "computer.use/v1",
];

fn reaches_network(tag: &str) -> bool {
    let bare = tag.split_once(':').map_or(tag, |(_, bare)| bare);
    NETWORK_CAPABILITIES.contains(&bare)
}

/// The network reach of a session's plan, read from its composition's
/// capability tags, never from which module provides a tool. `None` (no plan)
/// and a plan without a readable composition are [`Network::Unknown`].
pub fn network_for_plan(plan: Option<&Value>) -> Network {
    let Some(providers) = plan
        .and_then(|plan| plan.pointer("/composition/providers"))
        .and_then(Value::as_array)
    else {
        return Network::Unknown;
    };
    network_for_capabilities(
        providers
            .iter()
            .filter_map(|provider| provider["tools"].as_array())
            .flatten()
            .filter_map(|tool| tool["capabilities"].as_array())
            .flatten()
            .filter_map(Value::as_str),
    )
}

/// The network reach of a known tool set, given every capability tag its
/// tools carry: [`Network::Yes`] when any tag reaches the network, else
/// [`Network::No`].
pub fn network_for_capabilities<'a>(tags: impl IntoIterator<Item = &'a str>) -> Network {
    if tags.into_iter().any(reaches_network) {
        Network::Yes
    } else {
        Network::No
    }
}

/// Session binding fields shared by Entorhinal's registration request and reply.
/// `runner` and `network` are never echoed; `network` is sent only when
/// Entorhinal advertises that it accepts the field.
#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Registration {
    pub agent_id: String,
    pub ref_kind: String,
    #[serde(rename = "ref")]
    pub session_ref: String,
    pub harness: String,
    pub session_id: String,
    pub project_root: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runner: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub network: Option<Network>,
    #[serde(skip)]
    delegated: bool,
}

/// Entorhinal's acknowledgement of a registration. It never carries `runner`.
#[derive(Debug, Deserialize, PartialEq, Eq)]
struct Acknowledged {
    agent_id: String,
    ref_kind: String,
    #[serde(rename = "ref")]
    session_ref: String,
    harness: String,
    session_id: String,
    project_root: Option<String>,
}

impl Registration {
    /// A head registers its session id exactly as core sends on it, Broca heads
    /// included: readers open the runner with `session_id`. The reference of a
    /// session a runner module hosts is the runner contract's session ref (a
    /// hash of runner, harness and session), because a move's participants
    /// look the session up by it; Broca refuses a raw id there. Broca worker
    /// sessions register through `broca`, whose callers pass the labelled bind
    /// identity.
    pub fn head(agent_id: &str, harness: &str, project_root: &str, session: &str) -> Self {
        Self {
            agent_id: agent_id.into(),
            ref_kind: format!("{harness}-session"),
            session_ref: match hosting_runner(harness) {
                Some(runner) => crate::session_ref::hosted(runner, harness, session),
                None => session.into(),
            },
            harness: harness.into(),
            session_id: session.into(),
            project_root: project_root.into(),
            runner: hosting_runner(harness).map(Into::into),
            network: None,
            delegated: false,
        }
    }

    /// A runner hosts the native harness session; adopting it does not change
    /// the session's reference or turn it into a Broca session. A Broca head
    /// started on an existing `ses_…` id keeps that bare id, because adding
    /// Broca's `alfonso:` worker label would point readers at an empty session.
    pub fn runner_head(binding: &prefrontal_core_store::runner_head::RunnerHeadBinding) -> Self {
        Self {
            runner: Some(binding.runner_module.clone()),
            ..Self::head(
                &binding.agent_id,
                &binding.harness,
                &binding.project_root,
                &binding.native_session,
            )
        }
    }

    pub fn broca(agent_id: &str, harness: &str, project_root: &str, session: &str) -> Self {
        Self::worker("broca", agent_id, harness, project_root, session)
    }

    pub fn worker(
        runner: &str,
        agent_id: &str,
        harness: &str,
        project_root: &str,
        session: &str,
    ) -> Self {
        Self {
            delegated: true,
            ref_kind: "broca-session".into(),
            runner: Some(runner.into()),
            session_ref: crate::session_ref::hosted(runner, harness, session),
            // The caller supplies Broca's already-bound identity. Preserve it,
            // including legacy bindings created before core labelled sessions.
            session_id: session.into(),
            ..Self::head(agent_id, harness, project_root, session)
        }
    }

    /// Carry `network` only when Entorhinal advertises
    /// `agent.set_session_network`, the release that accepts the field; an
    /// older Entorhinal refuses unknown registration fields.
    pub fn with_network(mut self, network: Network, network_advertised: bool) -> Self {
        self.network = network_advertised.then_some(network);
        self
    }

    pub fn params(&self) -> Value {
        serde_json::to_value(self).expect("registration fields serialize")
    }

    fn acknowledged_by(&self, reply: &Acknowledged) -> bool {
        reply.agent_id == self.agent_id
            && reply.ref_kind == self.ref_kind
            && reply.session_ref == self.session_ref
            && reply.harness == self.harness
            && reply.session_id == self.session_id
            && reply.project_root.as_deref() == Some(self.project_root.as_str())
    }
}

/// Whether the daemon catalog shows Entorhinal serving `agent.end_session`.
/// The optional `runner` registration field shipped in the same Entorhinal
/// release, so this one operation gates both. A missing or unreadable catalog
/// is not a claim of support.
pub fn catalog_advertises_session_lifecycle(modules: &[Value]) -> bool {
    catalog_advertises(modules, END)
}

/// Whether the daemon catalog shows Entorhinal serving `operation`.
pub fn catalog_advertises(modules: &[Value], operation: &str) -> bool {
    modules.iter().any(|module| {
        module["module_id"] == ENTORHINAL_MODULE_ID
            && module["roles"].as_array().is_some_and(|roles| {
                roles.iter().any(|role| {
                    role["operations"].as_array().is_some_and(|operations| {
                        operations
                            .iter()
                            .any(|operation_entry| operation_entry["name"] == operation)
                    })
                })
            })
    })
}

/// The open-only list filter shipped in Entorhinal 0.1.44. The daemon's
/// module_version is authoritative; missing, malformed or prerelease versions
/// below that release do not permit the new request field.
pub fn catalog_advertises_open_sessions(modules: &[Value]) -> bool {
    catalog_module_version(modules).is_some_and(|version| version >= semver::Version::new(0, 1, 44))
}

pub fn catalog_advertises_user_time_zone(modules: &[Value]) -> bool {
    // user.set predates its time_zone field, so its name alone isn't enough.
    catalog_module_version(modules).is_some_and(|version| version >= semver::Version::new(0, 1, 75))
}

/// Entorhinal's module version from the daemon catalog, for a gate no
/// operation name can stand in for. A missing or unreadable version is not a
/// claim of support.
pub fn catalog_module_version(modules: &[Value]) -> Option<semver::Version> {
    modules
        .iter()
        .find(|module| module["module_id"] == ENTORHINAL_MODULE_ID)
        .and_then(|module| module["module_version"].as_str())
        .and_then(|version| semver::Version::parse(version).ok())
}

/// Whether this Entorhinal re-keys a live binding in place when its session
/// registers again under a new reference. Separate from [`LifecycleGate`] because it gates by module
/// version, not by an operation name.
pub fn runner_reference_advertised(modules: &[Value]) -> bool {
    catalog_module_version(modules).is_some_and(|version| {
        version >= crate::entorhinal_session_sync::RUNNER_REFERENCE_ENTORHINAL
    })
}

/// How long a catalog reading of Entorhinal's lifecycle support is reused.
/// Short enough that an Entorhinal upgraded while core runs is noticed soon.
const LIFECYCLE_ADVERTISEMENT_TTL: Duration = Duration::from_secs(300);

/// Cached catalog support, shared by every caller in the process.
/// [`LifecycleGate::shared`] reads `agent.end_session`;
/// [`LifecycleGate::network`] reads `agent.set_session_network`
/// (which also gates the registration's `network`).
/// [`LifecycleGate::open_sessions`] instead gates the list filter by module version.
pub struct LifecycleGate {
    operation: &'static str,
    open_sessions_filter: bool,
    reading: std::sync::Mutex<Option<(bool, std::time::Instant)>>,
    refreshing: std::sync::atomic::AtomicBool,
}

impl LifecycleGate {
    pub const fn for_operation(operation: &'static str) -> Self {
        Self {
            operation,
            open_sessions_filter: false,
            reading: std::sync::Mutex::new(None),
            refreshing: std::sync::atomic::AtomicBool::new(false),
        }
    }

    pub fn shared() -> &'static LifecycleGate {
        static GATE: LifecycleGate = LifecycleGate::for_operation(END);
        &GATE
    }

    pub fn network() -> &'static LifecycleGate {
        static GATE: LifecycleGate = LifecycleGate::for_operation(SET_NETWORK);
        &GATE
    }

    /// Separate from operation-name gates: agent.sessions predates its open
    /// filter, so merely listing that operation is not evidence of support.
    pub fn open_sessions() -> &'static LifecycleGate {
        static GATE: LifecycleGate = LifecycleGate {
            operation: "agent.sessions",
            open_sessions_filter: true,
            reading: std::sync::Mutex::new(None),
            refreshing: std::sync::atomic::AtomicBool::new(false),
        };
        &GATE
    }

    /// The last reading, fresh or not, and whether it is older than the TTL.
    fn last_reading(&self) -> Option<(bool, bool)> {
        self.reading
            .lock()
            .expect("lifecycle gate poisoned")
            .map(|(advertised, read_at)| {
                (advertised, read_at.elapsed() >= LIFECYCLE_ADVERTISEMENT_TTL)
            })
    }

    fn store(&self, advertised: bool) {
        *self.reading.lock().expect("lifecycle gate poisoned") =
            Some((advertised, std::time::Instant::now()));
    }

    async fn read(
        &self,
        connection_file: &std::path::Path,
        catalog_consumer: &crate::catalog_follower::CatalogSlot,
    ) -> Option<bool> {
        match crate::catalog_follower::read_daemon_catalog_modules_for(
            connection_file,
            catalog_consumer,
            "",
            self.operation,
        )
        .await
        {
            Ok(modules) => Some(if self.open_sessions_filter {
                catalog_advertises_open_sessions(&modules)
            } else {
                catalog_advertises(&modules, self.operation)
            }),
            Err(error) => {
                tracing::debug!(operation = self.operation, error = %error.message, "Entorhinal operation advertisement unreadable");
                None
            }
        }
    }

    /// Read the catalog when the cached answer is missing or stale. An
    /// unreadable catalog answers false and is not cached.
    pub async fn advertised(
        &self,
        connection_file: &std::path::Path,
        catalog_consumer: &crate::catalog_follower::CatalogSlot,
    ) -> bool {
        if let Some((advertised, false)) = self.last_reading() {
            return advertised;
        }
        match self.read(connection_file, catalog_consumer).await {
            Some(advertised) => {
                self.store(advertised);
                advertised
            }
            None => false,
        }
    }

    /// The last known answer without waiting: a send must never wait on a
    /// catalog read. A missing or stale answer starts one background refresh,
    /// and until it lands the last known answer (false if none) stands.
    pub fn advertised_now(
        &'static self,
        connection_file: &std::path::Path,
        catalog_consumer: &crate::catalog_follower::CatalogSlot,
    ) -> bool {
        let reading = self.last_reading();
        if !matches!(reading, Some((_, false)))
            && !self
                .refreshing
                .swap(true, std::sync::atomic::Ordering::AcqRel)
        {
            let connection_file = connection_file.to_path_buf();
            let catalog_consumer = Arc::clone(catalog_consumer);
            tokio::spawn(async move {
                if let Some(advertised) = self.read(&connection_file, &catalog_consumer).await {
                    self.store(advertised);
                }
                self.refreshing
                    .store(false, std::sync::atomic::Ordering::Release);
            });
        }
        reading.is_some_and(|(advertised, _)| advertised)
    }
}

/// `agent.end_session` params: `{harness, session, runner?}`.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct EndSession {
    pub harness: String,
    pub session: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub runner: Option<String>,
}

impl EndSession {
    pub fn placed(
        placement: &prefrontal_core::manager::substrate::WorkerPlacement,
        session: &str,
    ) -> Self {
        Self {
            harness: placement.harness.clone(),
            runner: Some(placement.module.clone()),
            session: session.into(),
        }
    }
    pub fn new(harness: &str, session: &str) -> Self {
        Self {
            harness: harness.into(),
            session: session.into(),
            runner: hosting_runner(harness).map(Into::into),
        }
    }

    pub fn params(&self) -> Value {
        serde_json::to_value(self).expect("end-session fields serialize")
    }
}

/// The settled answers shared by ordinary and runnerless-only ends.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EndOutcome {
    /// `{found: true, ended_at_ms}`. A repeat answers the same first end time.
    Ended { ended_at_ms: i64 },
    /// `{found: false}`: Entorhinal has no binding for this session.
    NotFound,
    /// The binding is recorded under another runner, named in the refusal.
    RunnerMismatch { recorded_runner: Option<String> },
}

#[derive(Deserialize)]
struct EndReply {
    found: bool,
    #[serde(default)]
    ended_at_ms: Option<i64>,
}

pub async fn end_session(
    service: &dyn SessionService,
    request: &EndSession,
) -> Result<EndOutcome, ErrorBody> {
    end_session_with_params(service, request.params()).await
}

/// End only if Entorhinal still has no runner recorded for the binding.
/// `Ok(None)` means a runner holds it and the binding was left untouched.
pub(crate) async fn end_session_if_runnerless(
    service: &dyn SessionService,
    harness: &str,
    session: &str,
) -> Result<Option<EndOutcome>, ErrorBody> {
    let params = json!({"harness": harness, "session": session, "if_runnerless": true});
    match end_session_with_params(service, params).await {
        Err(error) if error.code == "runner_present" => Ok(None),
        outcome => outcome.map(Some),
    }
}

async fn end_session_with_params(
    service: &dyn SessionService,
    params: Value,
) -> Result<EndOutcome, ErrorBody> {
    let bytes = match service.call(END, params).await {
        Ok(bytes) => bytes,
        Err(error) if error.code == "runner_mismatch" => {
            let recorded_runner = error
                .detail
                .as_ref()
                .and_then(|detail| detail["runner"].as_str())
                .map(str::to_owned);
            return Ok(EndOutcome::RunnerMismatch { recorded_runner });
        }
        Err(error) => return Err(error),
    };
    let reply = serde_json::from_slice::<Envelope<EndReply>>(&bytes)
        .map_err(|e| ErrorBody::new("invalid_reply", e.to_string()))?
        .result;
    match (reply.found, reply.ended_at_ms) {
        (true, Some(ended_at_ms)) => Ok(EndOutcome::Ended { ended_at_ms }),
        (false, None) => Ok(EndOutcome::NotFound),
        _ => Err(ErrorBody::new(
            "invalid_reply",
            "Entorhinal end_session reply pairs found with a missing or unexpected end time",
        )),
    }
}

pub fn request_bytes(method: &str, params: Value) -> Vec<u8> {
    serde_json::to_vec(&json!({"method":method,"params":params})).expect("request serializes")
}

/// `agent-session-role/v1` is the whole promise: an Entorhinal that declares it
/// accepts `role` on `agent.register_session`. `agent.sessions` is an operation
/// name, never a declared capability, so it must not be required here.
fn session_role_advertised(catalog: &subc_client_rs::CatalogList) -> bool {
    catalog.modules.iter().any(|module| {
        module.module_id == ENTORHINAL_MODULE_ID
            && module.capabilities.as_ref().is_some_and(|capabilities| {
                capabilities
                    .provides
                    .iter()
                    .any(|cap| cap == "agent-session-role/v1")
            })
    })
}

#[async_trait::async_trait]
pub trait SessionService: Send + Sync {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, ErrorBody>;

    /// Only `Ok(false)` is a confirmed absence; a failed read cannot clear a binding.
    async fn runner_head_held(
        &self,
        _runner: &str,
        _harness: &str,
        _session: &str,
    ) -> Result<bool, ErrorBody> {
        Err(ErrorBody::new(
            "status_unreadable",
            "Runner head status unavailable",
        ))
    }

    async fn end_session_advertised(&self) -> bool {
        false
    }

    async fn user_time_zone_advertised(&self) -> bool {
        false
    }

    /// A binding must not end while its source log can still change. Services
    /// without a readable Broca index fail closed and let the sync retry.
    async fn broca_session_finished(
        &self,
        _root: &str,
        _session: &str,
    ) -> Result<BrocaSessionEndState, ErrorBody> {
        Err(ErrorBody::new(
            "status_unreadable",
            "Broca status unavailable",
        ))
    }

    async fn worker_session_finished(
        &self,
        root: &str,
        request: &EndSession,
    ) -> Result<BrocaSessionEndState, ErrorBody> {
        if request.runner.as_deref() == Some("broca") && request.harness == "broca" {
            self.broca_session_finished(root, &request.session).await
        } else {
            Err(ErrorBody::new(
                "status_unreadable",
                "the worker session's status couldn't be read from its runner",
            ))
        }
    }

    /// Entorhinal 0.1.44 first accepts the open-only session list filter.
    /// An unreadable version is not permission to send the new request field.
    async fn open_sessions_advertised(&self) -> bool {
        false
    }

    /// Whether this Entorhinal accepts `network` on registrations and serves
    /// `agent.set_session_network`. A service that cannot read the daemon
    /// catalog answers false, so it sends nothing new.
    async fn network_advertised(&self) -> bool {
        false
    }

    async fn session_role_advertised(&self) -> bool {
        false
    }

    /// Whether this Entorhinal re-keys a live binding in place when its
    /// session registers again under a new reference (0.1.43 and later). A service that cannot read the daemon catalog
    /// answers false, so no session is registered again for it.
    async fn runner_reference_advertised(&self) -> bool {
        false
    }
}

pub struct SubcSessionService {
    pub connection_file: PathBuf,
    pub project_root: PathBuf,
    pub catalog_consumer: crate::catalog_follower::CatalogSlot,
}

pub(crate) fn call_error_variant(error: &CallError) -> &'static str {
    match error {
        CallError::DaemonTooOld { .. } => "CallError::DaemonTooOld",
        CallError::NotSent(_) => "CallError::NotSent",
        CallError::OutcomeUnknown(_) => "CallError::OutcomeUnknown",
        CallError::Module(_) => "CallError::Module",
        CallError::RouteDead(_) => "CallError::RouteDead",
        CallError::SubscriptionBackpressure(_) => "CallError::SubscriptionBackpressure",
        CallError::StaleRouteHandle(_) => "CallError::StaleRouteHandle",
        CallError::CapabilityUnprovided { .. } => "CallError::CapabilityUnprovided",
        CallError::CapabilityAmbiguous { .. } => "CallError::CapabilityAmbiguous",
        CallError::InvalidCapabilityIdentifier { .. } => "CallError::InvalidCapabilityIdentifier",
    }
}

#[async_trait::async_trait]
impl SessionService for SubcSessionService {
    async fn end_session_advertised(&self) -> bool {
        LifecycleGate::shared()
            .advertised(&self.connection_file, &self.catalog_consumer)
            .await
    }

    async fn user_time_zone_advertised(&self) -> bool {
        crate::catalog_follower::read_daemon_catalog_modules_for(
            &self.connection_file,
            &self.catalog_consumer,
            "",
            "user.set",
        )
        .await
        .is_ok_and(|modules| catalog_advertises_user_time_zone(&modules))
    }

    async fn open_sessions_advertised(&self) -> bool {
        LifecycleGate::open_sessions()
            .advertised(&self.connection_file, &self.catalog_consumer)
            .await
    }

    async fn runner_head_held(
        &self,
        runner: &str,
        harness: &str,
        session: &str,
    ) -> Result<bool, ErrorBody> {
        use cortexkit_role_llm_runner::ops::SESSION_HEAD;

        let timeout = Duration::from_secs(4);
        let read = async {
            let route = crate::entorhinal_route::ManagementRoute::shared(
                &self.connection_file,
                BindIdentity::new(prefrontal_core::MODULE_ID, "agent-sessions"),
            );
            let consumer = route
                .consumer()
                .await
                .map_err(|error| ErrorBody::new("status_unreadable", error.to_string()))?;
            let reply = consumer
                .call(
                    RouteTarget::ManagementSurface {
                        module_id: runner.into(),
                    },
                    // A Broca head may have a bare ID. Adding the worker prefix
                    // would read a different session and could falsely report absence.
                    BindIdentity::new(harness, session),
                    request_bytes(SESSION_HEAD, json!({})),
                    CallOptions {
                        timeout,
                        ..Default::default()
                    },
                )
                .await;
            runner_head_result_held(reply, runner)
        };
        tokio::time::timeout(timeout, read)
            .await
            .map_err(|_| ErrorBody::new("timeout", "Runner head status read timed out"))?
    }

    async fn worker_session_finished(
        &self,
        root: &str,
        request: &EndSession,
    ) -> Result<BrocaSessionEndState, ErrorBody> {
        let read = async {
            let placement = prefrontal_core::manager::substrate::WorkerPlacement::new(
                request.runner.as_deref().unwrap_or("broca"),
                Some(&request.harness),
            );
            let consumer = crate::llm_runner_consumer::LlmRunnerConsumer::connect_placement(
                &self.connection_file,
                &placement,
            )
            .await
            .map_err(|e| ErrorBody::new("status_unreadable", e.to_string()))?;
            worker_head_end_state(
                consumer
                    .session_head(Path::new(root), &request.session)
                    .await,
            )
        };
        tokio::time::timeout(Duration::from_secs(4), read)
            .await
            .map_err(|_| {
                ErrorBody::new(
                    "status_unreadable",
                    "the runner didn't answer a session status read in time",
                )
            })?
    }

    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, ErrorBody> {
        let timeout = Duration::from_secs(4);
        // After a lost reply, let the next stale head pass check the binding
        // again before it writes. A repair registration omits the root.
        let retry = if (method == "user.set" && params["field"] == "time_zone")
            || (method == END && params["if_runnerless"] == true)
            || (method == END && params["harness"] == "opencode2" && params.get("runner").is_none())
            || (method == REGISTER && params.get("project_root").is_none())
        {
            crate::entorhinal_route::Retry::BeforeRequest
        } else {
            crate::entorhinal_route::Retry::Transport
        };
        let call = async {
            let message = |error: &CallError| {
                if method == WHERE_MANY {
                    format!("{}: {error}", call_error_variant(error))
                } else {
                    error.to_string()
                }
            };
            let options = CallOptions {
                timeout,
                ..Default::default()
            };
            let route = crate::entorhinal_route::ManagementRoute::shared(
                &self.connection_file,
                BindIdentity::new(prefrontal_core::MODULE_ID, "agent-sessions"),
            );
            route
                .call(
                    request_bytes(method, params),
                    options.clone(),
                    options,
                    retry,
                )
                .await
                .map_err(|e| match e {
                    crate::entorhinal_route::RouteError::Connect(error) => {
                        ErrorBody::new("transport_failure", error)
                    }
                    crate::entorhinal_route::RouteError::Open(error) => {
                        ErrorBody::new("entorhinal_unavailable", message(&error))
                    }
                    crate::entorhinal_route::RouteError::Request(CallError::Module(mut body)) => {
                        if method == WHERE_MANY {
                            body.message = format!("CallError::Module: {}", body.message);
                        }
                        body
                    }
                    crate::entorhinal_route::RouteError::Request(error) => {
                        ErrorBody::new("transport_failure", message(&error))
                    }
                })
        };
        tokio::time::timeout(timeout, call)
            .await
            .map_err(|_| ErrorBody::new("timeout", format!("Entorhinal {method} timed out")))?
    }

    async fn network_advertised(&self) -> bool {
        LifecycleGate::network()
            .advertised(&self.connection_file, &self.catalog_consumer)
            .await
    }

    async fn session_role_advertised(&self) -> bool {
        self.catalog_consumer
            .lock()
            .await
            .as_ref()
            .and_then(|consumer| consumer.watched_catalog())
            .as_deref()
            .is_some_and(session_role_advertised)
    }

    async fn runner_reference_advertised(&self) -> bool {
        match crate::catalog_follower::read_daemon_catalog_modules_for(
            &self.connection_file,
            &self.catalog_consumer,
            "",
            "agent.sessions",
        )
        .await
        {
            Ok(modules) => runner_reference_advertised(&modules),
            Err(error) => {
                tracing::debug!(error = %error.message, "Entorhinal version unreadable");
                false
            }
        }
    }
}

fn runner_head_result_held(
    reply: Result<Vec<u8>, CallError>,
    runner: &str,
) -> Result<bool, ErrorBody> {
    use crate::llm_runner_consumer::{MODULE_ID, THALAMUS_MODULE_ID};
    use cortexkit_role_llm_runner::errors::EXPIRED;

    match reply {
        Ok(bytes) => runner_head_reply_held(&bytes, runner == THALAMUS_MODULE_ID),
        Err(CallError::Module(body))
            if runner == MODULE_ID && matches!(body.code.as_str(), "unknown_session" | EXPIRED) =>
        {
            Ok(false)
        }
        Err(error) => Err(ErrorBody::new("status_unreadable", error.to_string())),
    }
}

fn runner_head_reply_held(bytes: &[u8], accepts_unwritten: bool) -> Result<bool, ErrorBody> {
    use cortexkit_role_llm_runner::{ops::SESSION_HEAD, read::HeadMeta};

    let head: Value = crate::llm_runner_consumer::parse_envelope(SESSION_HEAD, bytes)
        .map_err(|error| ErrorBody::new("invalid_reply", error.to_string()))?;
    let meta: HeadMeta = serde_json::from_value(head.clone())
        .map_err(|error| ErrorBody::new("invalid_reply", error.to_string()))?;
    if meta.incarnation.is_empty() {
        return Err(ErrorBody::new(
            "invalid_reply",
            "Runner head reply has no incarnation",
        ));
    }
    // Third-Party Harnesses returns an unwritten head for an absent record. Compare
    // the whole wire value; unrecognized metadata is not proof of absence.
    let unwritten = serde_json::to_value(HeadMeta::empty(meta.history_version, meta.incarnation))
        .expect("an unwritten head serializes");
    if accepts_unwritten && head == unwritten {
        return Ok(false);
    }
    // A held session need not have run yet. A recorded head, update time, or
    // last run confirms it, unless the runner says the host is unknown.
    if head["host"] != "unknown"
        && (meta.head.is_some() || meta.updated_at.is_some() || meta.last_run_state.is_some())
    {
        return Ok(true);
    }
    Err(ErrorBody::new(
        "status_unreadable",
        "Runner head status inconclusive",
    ))
}

#[cfg(test)]
#[test]
fn runnerless_thalamus_head_check_distinguishes_unwritten_held_and_unknown() {
    use cortexkit_role_llm_runner::read::HeadMeta;

    let unwritten = serde_json::to_value(HeadMeta::empty(17, "inc_unwritten")).unwrap();
    let check = |head: &Value| {
        runner_head_reply_held(&serde_json::to_vec(&json!({"result":head})).unwrap(), true)
    };
    assert!(!check(&unwritten).unwrap());
    for (field, value) in [
        ("input", json!({"attachments":"unknown"})),
        ("host", json!("unknown")),
        ("new_field", json!(true)),
    ] {
        let mut uncertain = unwritten.clone();
        uncertain[field] = value;
        assert!(
            check(&uncertain).is_err(),
            "{field} is not evidence of a held record"
        );
    }
    assert!(check(&json!({})).is_err());
    let mut held = unwritten;
    held["updated_at"] = json!(123);
    assert!(check(&held).unwrap());
}

#[cfg(test)]
#[test]
fn runnerless_broca_head_check_distinguishes_held_absent_and_unknown() {
    let held = include_bytes!(
        "../../../test-vectors/broca-session-retention-1123/retention.assigned.head.json"
    );
    let deleted = include_bytes!(
        "../../../test-vectors/broca-session-retention-1123/retention.deleted.head.json"
    );
    let absent = || CallError::Module(serde_json::from_slice::<ErrorBody>(deleted).unwrap());

    assert!(runner_head_result_held(Ok(held.to_vec()), "broca").unwrap());
    assert!(!runner_head_result_held(Err(absent()), "broca").unwrap());
    assert!(runner_head_result_held(Err(absent()), "thalamus-harness").is_err());
    assert!(runner_head_result_held(Ok(b"{\"result\":{}}".to_vec()), "broca").is_err());
}

/// A terminal last run also proves Broca has no queued send: the queue drains
/// immediately behind the running run. Active, paused, unknown and malformed
/// heads are not proof that the source log is frozen. An absent last run means
/// Broca has no run to wait for; failed index reads arrive as errors, not empty heads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BrocaSessionEndState {
    Finished,
    NoRun,
}

fn worker_head_end_state(
    reply: Result<Value, crate::llm_runner_consumer::LlmRunnerConsumerError>,
) -> Result<BrocaSessionEndState, ErrorBody> {
    use crate::llm_runner_consumer::LlmRunnerConsumerError;

    match reply {
        Ok(head) => broca_head_finished(&head),
        // An absent session cannot keep this Entorhinal binding live. This is
        // not a run status: the cleanup pass only checks sessions it can end.
        Err(LlmRunnerConsumerError::Module { method, code, .. })
            if method == cortexkit_role_llm_runner::ops::SESSION_HEAD
                && matches!(
                    code.as_str(),
                    "unknown_session" | cortexkit_role_llm_runner::errors::EXPIRED
                ) =>
        {
            Ok(BrocaSessionEndState::Finished)
        }
        Err(error) => Err(ErrorBody::new("status_unreadable", error.to_string())),
    }
}

#[cfg(test)]
#[path = "broca_session_retention_tests.rs"]
mod broca_session_retention_tests;

pub fn broca_head_finished(head: &Value) -> Result<BrocaSessionEndState, ErrorBody> {
    let Some(head) = head.as_object() else {
        return Err(ErrorBody::new(
            "status_unreadable",
            "Broca head is not an object",
        ));
    };
    if head.get("last_run_state").is_none_or(Value::is_null) {
        return Ok(BrocaSessionEndState::NoRun);
    }
    match head
        .get("last_run_state")
        .and_then(|run| run["state"].as_str())
    {
        Some(
            "completed"
            | "interrupted"
            | "max_steps"
            | "budget_exhausted"
            | "context_ceiling"
            | "cancelled"
            | "error"
            | "transform_unavailable",
        ) => Ok(BrocaSessionEndState::Finished),
        _ => Err(ErrorBody::new(
            "session_not_finished",
            "Broca last run is not known terminal",
        )),
    }
}

/// The release record a `session.head` carries while the session's deletion is
/// pending, parsed from the raw head. It is optional because nothing here reads
/// it yet: the head is decoded field by field for the one fact core needs, so a
/// newer runner's additive members (this one, for example) never make it
/// unreadable.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Deserialize)]
pub struct SessionReleased {
    pub at_ms: u64,
    pub delete_after_ms: u64,
}

/// The release record of a `session.head` reply, when the runner reported one.
pub fn session_released(head: &Value) -> Option<SessionReleased> {
    serde_json::from_value(head.get("released")?.clone()).ok()
}

fn refused(agent_id: &str, method: &str, error: ErrorBody) -> ErrorBody {
    ErrorBody {
        code: "agent_claim_unavailable".into(),
        message: format!(
            "{method} for agent:{agent_id} failed: {}: {}",
            error.code, error.message
        ),
        detail: Some(
            json!({"agent_id":agent_id,"cause":error.code,"upstream_detail":error.detail}),
        ),
    }
}

#[derive(Deserialize)]
struct Envelope<T> {
    result: T,
}

async fn where_agent(
    service: &dyn SessionService,
    agent_id: &str,
) -> Result<AgentWhereReply, ErrorBody> {
    let request = Request::new(WHERE, AgentWhereParams::new(agent_id.to_owned()));
    let bytes = service
        .call(
            &request.method,
            serde_json::to_value(request.params).expect("agent.where params serialize"),
        )
        .await
        .map_err(|e| refused(agent_id, WHERE, e))?;
    let view = match serde_json::from_slice::<Outcome<AgentWhereReply>>(&bytes).map_err(|e| {
        refused(
            agent_id,
            WHERE,
            ErrorBody::new("invalid_reply", e.to_string()),
        )
    })? {
        Outcome::Success(reply) => reply.result,
        Outcome::Refusal(error) => {
            return Err(refused(
                agent_id,
                WHERE,
                ErrorBody {
                    code: String::from(error.code),
                    message: error.message,
                    detail: error.detail,
                },
            ));
        }
        _ => {
            return Err(refused(
                agent_id,
                WHERE,
                ErrorBody::new("invalid_reply", "unknown outcome"),
            ))
        }
    };
    // Epochs were unsigned in core's reader. A negative observation must not
    // become permission to flip a residence just because the shared type is signed.
    if view.epoch < 0 {
        return Err(refused(
            agent_id,
            WHERE,
            ErrorBody::new("invalid_reply", "negative claim epoch"),
        ));
    }
    Ok(view)
}

pub async fn check_not_moving(
    service: &dyn SessionService,
    agent_id: &str,
) -> Result<(), ErrorBody> {
    let view = where_agent(service, agent_id).await?;
    if let Presence::Present(moving) = view.moving {
        let side = String::from(moving.side);
        let step = String::from(moving.step);
        return Err(ErrorBody {
            code: "agent_moving".into(),
            message: format!("agent {agent_id} is moving: side={}, step={}", side, step),
            detail: Some(json!({"agent_id":agent_id,"moving":{
                "side":side,"step":step
            }})),
        });
    }
    if view.known && view.epoch > 0 && view.holder.is_none() && is_archived(&view.status) {
        return Err(archived_refusal());
    }
    Ok(())
}

pub(crate) fn is_archived(status: &WhereStatus) -> bool {
    String::from(status.clone()) == "archived"
}

fn archived_refusal() -> ErrorBody {
    ErrorBody::new(
        "agent_archived",
        "This Fonso is archived, so it runs on no computer. Restore it before starting its session.",
    )
}

pub async fn check_claim(service: &dyn SessionService, agent_id: &str) -> Result<(), ErrorBody> {
    let view = where_agent(service, agent_id).await?;
    if !view.known {
        return Err(refused(
            agent_id,
            WHERE,
            ErrorBody::new(
                "claim_unknown",
                "Entorhinal has not read a verified claim for this agent",
            ),
        ));
    }
    // Entorhinal distinguishes a verified absence from a claim it has never read.
    // Its last verified view remains usable offline: a failed refresh alone
    // must not revoke an already verified local claim.
    if view.known {
        if view.epoch > 0 && view.holder.is_none() && is_archived(&view.status) {
            return Err(archived_refusal());
        }
        match view.status {
            WhereStatus::Unclaimed if view.epoch == 0 && view.holder.is_none() => return Ok(()),
            WhereStatus::HeldHere
                if view.epoch >= 1 && view.holder.as_ref().is_some_and(|h| !h.is_empty()) =>
            {
                return Ok(())
            }
            WhereStatus::HeldElsewhere
                if view.epoch >= 1 && view.holder.as_ref().is_some_and(|h| !h.is_empty()) =>
            {
                return Err(ErrorBody {
                    code: "agent_held_elsewhere".into(),
                    message: format!("agent {agent_id} is held elsewhere at epoch {}", view.epoch),
                    detail: Some(json!({"holder":view.holder,"epoch":view.epoch})),
                });
            }
            _ => {}
        }
    }
    Err(refused(
        agent_id,
        WHERE,
        ErrorBody::new("invalid_reply", "unknown or inconsistent ownership verdict"),
    ))
}

pub async fn register(
    service: &dyn SessionService,
    request: &Registration,
) -> Result<(), ErrorBody> {
    crate::project_root_guard::check_project_root(
        std::path::Path::new(&request.project_root),
        "entorhinal_sessions::register",
    )?;
    let params = request.params();
    let bytes = if request.delegated && service.session_role_advertised().await {
        let mut with_role = params.clone();
        with_role["role"] = json!("delegated");
        match service.call(REGISTER, with_role).await {
            // The watch can still describe the previous Entorhinal release
            // after a downgrade. Retry only a refusal of the new field.
            Err(error) if refuses_session_role(&error) => service.call(REGISTER, params).await?,
            result => result?,
        }
    } else {
        service.call(REGISTER, params).await?
    };
    // A response must acknowledge this binding, not merely contain a result key.
    let binding = serde_json::from_slice::<Envelope<Acknowledged>>(&bytes)
        .map_err(|e| ErrorBody::new("invalid_reply", e.to_string()))?
        .result;
    if !request.acknowledged_by(&binding) {
        return Err(ErrorBody::new(
            "invalid_reply",
            "Entorhinal acknowledged a different session binding",
        ));
    }
    Ok(())
}

pub(crate) async fn register_head_runner(
    service: &dyn SessionService,
    agent: &str,
    ref_kind: &str,
    session_ref: &str,
    harness: &str,
    session: &str,
    runner: &str,
) -> Result<(), ErrorBody> {
    // Omit the project root and network so Entorhinal retains the stored values.
    let params = json!({
        "agent_id": agent, "ref_kind": ref_kind, "ref": session_ref,
        "harness": harness, "session_id": session, "runner": runner,
    });
    let bytes = service.call(REGISTER, params).await?;
    let binding = serde_json::from_slice::<Envelope<Acknowledged>>(&bytes)
        .map_err(|e| ErrorBody::new("invalid_reply", e.to_string()))?
        .result;
    if binding.agent_id != agent
        || binding.ref_kind != ref_kind
        || binding.session_ref != session_ref
        || binding.harness != harness
        || binding.session_id != session
    {
        return Err(ErrorBody::new(
            "invalid_reply",
            "Entorhinal acknowledged a different session binding",
        ));
    }
    Ok(())
}

fn refuses_session_role(error: &ErrorBody) -> bool {
    // Only an Entorhinal that doesn't know the field refuses it. A release that
    // knows `role` accepts "delegated", so a value refusal there must surface:
    // retrying without the field would register the session as a head.
    error.code == "invalid_request"
        && (error
            .detail
            .as_ref()
            .and_then(|detail| detail["field"].as_str())
            == Some("role")
            || error.message.starts_with("unknown field `role`,"))
}

pub async fn register_head(
    service: &dyn SessionService,
    request: &Registration,
) -> Result<(), ErrorBody> {
    crate::project_root_guard::check_project_root(
        std::path::Path::new(&request.project_root),
        "entorhinal_sessions::register_head",
    )?;
    check_claim(service, &request.agent_id).await?;
    register(service, request).await.map_err(|error| {
        // Ownership may change between the read and the binding write.
        if error.code == "held_elsewhere" {
            ErrorBody {
                code: "agent_held_elsewhere".into(),
                message: format!(
                    "agent {} is held elsewhere: {}",
                    request.agent_id, error.message
                ),
                detail: error.detail,
            }
        } else if error.code == "agent_archived" {
            archived_refusal()
        } else {
            refused(&request.agent_id, REGISTER, error)
        }
    })
}

pub async fn register_runner_head(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    service: &dyn SessionService,
    binding: &prefrontal_core_store::runner_head::RunnerHeadBinding,
) {
    let result =
        register_head_and_record(store, service, &Registration::runner_head(binding)).await;
    if let Some(error) = result.err().filter(|error| error.code != "agent_archived") {
        tracing::warn!(agent_id = %binding.agent_id, error = %error.message,
            "Runner head Entorhinal registration failed; session sync will retry");
    }
}

pub async fn register_head_and_record(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    service: &dyn SessionService,
    request: &Registration,
) -> Result<(), ErrorBody> {
    let result = register_head(service, request).await;
    let residence_epoch = store
        .get_agent_row(&request.agent_id)
        .ok()
        .flatten()
        .and_then(|agent| agent.residence)
        .map_or(0, |residence| residence.epoch);
    let head = prefrontal_core_store::entorhinal_head_registration::HeadRegistration {
        agent_id: request.agent_id.clone(),
        harness: request.harness.clone(),
        native_session: request.session_id.clone(),
        project_root: request.project_root.clone(),
        runner: request.runner.clone(),
        residence_epoch,
        attempts: 0,
    };
    let failure = result
        .as_ref()
        .err()
        .map(|error| format!("{}: {}", error.code, error.message));
    if let Err(error) =
        store.record_entorhinal_head_registration(&head, crate::clock::now_ms(), failure.as_deref())
    {
        tracing::warn!(agent_id = %request.agent_id, %error, "Head Entorhinal registration receipt not recorded");
    }
    result
}

static BROCA_REGISTRATION_FAILURES: AtomicU64 = AtomicU64::new(0);

pub fn broca_registration_failures() -> u64 {
    BROCA_REGISTRATION_FAILURES.load(Ordering::Relaxed)
}

/// Attribution cannot stop accepted work: unlike heads, worker sessions do not
/// claim a residence. Count refusals for rollout monitoring and let Broca launch.
pub async fn register_broca(service: &dyn SessionService, request: &Registration) -> bool {
    if let Err(error) = register(service, request).await {
        BROCA_REGISTRATION_FAILURES.fetch_add(1, Ordering::Relaxed);
        tracing::warn!(agent_id = %request.agent_id, session = %request.session_id,
            code = %error.code, message = %error.message, "Entorhinal Broca session registration failed");
        return false;
    }
    true
}

/// Resolve only an initiating session, never an arbitrary head in its project.
/// A worker's child work inherits the agent of the head that launched the worker.
pub fn initiating_agent(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    session: &str,
) -> Option<String> {
    use prefrontal_core::manager::store::ManagerTaskStore;
    let mut session = session.to_owned();
    for _ in 0..8 {
        match store.resolve_live_agent_id_by_session_id(&session).ok()? {
            prefrontal_core_store::agent_registry::ResolveSessionAgent::Live(agent) => {
                return Some(agent)
            }
            prefrontal_core_store::agent_registry::ResolveSessionAgent::Ambiguous => return None,
            prefrontal_core_store::agent_registry::ResolveSessionAgent::NotFound => {}
        }
        let native = session.strip_prefix("alfonso:").unwrap_or(&session);
        let task = store
            .get_task_by_session(&session)
            .ok()
            .flatten()
            .or_else(|| store.get_task(native).ok().flatten())?;
        session = task.parent_session_id?;
    }
    None
}

#[derive(Default)]
pub struct BrocaRegistrations {
    runner: Option<String>,
    connection_file: Option<PathBuf>,
    pub catalog_consumer: crate::catalog_follower::CatalogSlot,
    initiators: std::sync::Mutex<std::collections::HashMap<String, (&'static str, Option<String>)>>,
    /// Session references already handled, each with which optional
    /// registration fields are settled. A reference registered before
    /// Entorhinal accepted `network` is not final: its next send
    /// after the advertisement registers it again with the field. A sending
    /// session is live, so that cannot reopen an ended binding.
    registered: std::sync::Mutex<std::collections::HashMap<String, Handled>>,
    /// The network reach of the plan each session reference was last sent
    /// with. A plan rides only on a session's first send, so a registration
    /// retried on a later send reads it from here.
    planned: std::sync::Mutex<std::collections::HashMap<String, Network>>,
    /// The network reach of sessions that declare their tools inline instead
    /// of sending a plan, keyed by session as [`Self::set_initiator`] is. Set
    /// by the code that chose the tools, which knows their capability tags.
    declared: std::sync::Mutex<std::collections::HashMap<String, Network>>,
    unattributed: std::sync::Mutex<std::collections::BTreeMap<&'static str, u64>>,
}

/// Which optional registration fields are settled for one session reference.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Handled {
    /// `network` went out, or the session is never registered.
    network: bool,
}

#[cfg(test)]
mod registration_retention_tests {
    use super::*;
    use crate::llm_runner_consumer::bind_identity;
    use crate::test_support::runner::ScriptedBroca;

    #[tokio::test]
    async fn finished_runner_sessions_release_registration_metadata() {
        let wire = ScriptedBroca::new(Arc::new(|_, _| {
            Box::pin(std::future::ready(Ok(
                serde_json::json!({"state":"deleted"}),
            )))
        }));
        let consumer = wire.consumer();
        let registrations = &consumer.session_registrations;
        let root = Path::new("/project");
        let counts = || {
            (
                registrations.initiators.lock().unwrap().len(),
                registrations.registered.lock().unwrap().len(),
                registrations.planned.lock().unwrap().len(),
                registrations.declared.lock().unwrap().len(),
            )
        };
        let baseline = counts();
        for generation in 0..32 {
            let session = format!("finished-{generation}");
            let identity = bind_identity(root, &session);
            let reference =
                crate::session_ref::hosted("broca", &identity.harness, &identity.session);
            registrations.set_initiator(&session, "sidekick", Some("agent".into()));
            registrations.declare_network(&session, Network::Unknown);
            registrations
                .registered
                .lock()
                .unwrap()
                .insert(reference.clone(), Handled::FINAL);
            registrations
                .planned
                .lock()
                .unwrap()
                .insert(reference, Network::Unknown);
            assert_ne!(counts(), baseline);
            if generation % 2 == 0 {
                consumer.close_ephemeral_routes(root, identity).await;
            } else {
                consumer.release_session(root, &session).await.unwrap();
            }
            assert_eq!(counts(), baseline);
        }
    }
}

impl Handled {
    const FINAL: Self = Self { network: true };
}

/// Entorhinal's catalog answers for the optional registration fields.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Advertised {
    /// `agent.set_session_network` is served, so `network` is accepted.
    pub network: bool,
}

impl BrocaRegistrations {
    pub fn with_runner(mut self, runner: &str) -> Self {
        self.runner = Some(runner.into());
        self
    }
    pub fn with_catalog_consumer(mut self, consumer: crate::catalog_follower::CatalogSlot) -> Self {
        self.catalog_consumer = consumer;
        self
    }

    pub fn new(connection_file: PathBuf) -> Self {
        Self {
            connection_file: Some(connection_file),
            ..Self::default()
        }
    }

    pub fn set_initiator(&self, session: &str, class: &'static str, agent: Option<String>) {
        self.initiators
            .lock()
            .expect("session initiators poisoned")
            .insert(session.into(), (class, agent));
    }

    /// Record the network reach of `session`'s inline tool declarations.
    pub fn declare_network(&self, session: &str, network: Network) {
        self.declared
            .lock()
            .expect("session networks poisoned")
            .insert(session.into(), network);
    }

    pub fn unattributed_counts(&self) -> std::collections::BTreeMap<&'static str, u64> {
        self.unattributed
            .lock()
            .expect("session counters poisoned")
            .clone()
    }

    pub(crate) fn forget(&self, identity: &BindIdentity) {
        let reference = crate::session_ref::hosted(
            self.runner.as_deref().unwrap_or("broca"),
            &identity.harness,
            &identity.session,
        );
        let native = crate::llm_runner_consumer::unwrap_broca_session(&identity.session);
        self.initiators
            .lock()
            .expect("session initiators poisoned")
            .remove(native);
        self.registered
            .lock()
            .expect("session registrations poisoned")
            .remove(&reference);
        self.planned
            .lock()
            .expect("session plans poisoned")
            .remove(&reference);
        self.declared
            .lock()
            .expect("session networks poisoned")
            .remove(native);
    }

    /// Register the session `identity` names before its send goes out.
    /// `plan_network` is the network reach of the plan this send carries, or
    /// `None` when it carries none.
    pub async fn before_send(
        &self,
        store: Option<&prefrontal_core_store::AlfonsoCoreStore>,
        identity: &BindIdentity,
        project_root: &Path,
        plan_network: Option<Network>,
    ) {
        let Some(connection_file) = &self.connection_file else {
            return;
        };
        let service = SubcSessionService {
            connection_file: connection_file.clone(),
            project_root: project_root.to_path_buf(),
            catalog_consumer: Arc::clone(&self.catalog_consumer),
        };
        let advertised = Advertised {
            network: LifecycleGate::network()
                .advertised_now(connection_file, &self.catalog_consumer),
        };
        self.before_send_using(
            store,
            identity,
            project_root,
            &service,
            advertised,
            plan_network,
        )
        .await;
    }

    pub async fn before_send_using(
        &self,
        store: Option<&prefrontal_core_store::AlfonsoCoreStore>,
        identity: &BindIdentity,
        project_root: &Path,
        service: &dyn SessionService,
        advertised: Advertised,
        plan_network: Option<Network>,
    ) {
        use prefrontal_core::manager::store::ManagerTaskStore;
        let Some(store) = store else { return };
        let root = project_root.to_string_lossy();
        let runner = self.runner.as_deref().unwrap_or("broca");
        let reference = crate::session_ref::hosted(runner, &identity.harness, &identity.session);
        if let Some(network) = plan_network {
            let previous = self
                .planned
                .lock()
                .expect("session plans poisoned")
                .insert(reference.clone(), network);
            // A plan rides only on a session's first send, so no path changes
            // a registered session's reach today. If one ever does, it must
            // write the change through `agent.set_session_network`: a removal
            // writes `no` before the new tools take effect, a grant writes
            // `yes` only after they have. Until then the registered value
            // stands, so say so.
            if previous.is_some_and(|previous| previous != network) {
                tracing::warn!(session = %identity.session, ?previous, ?network,
                    "a later send changed this session's network reach; Entorhinal keeps the registered value");
            }
        }
        if let Some(handled) = self
            .registered
            .lock()
            .expect("session registrations poisoned")
            .get(&reference)
        {
            let network_pending = !handled.network && advertised.network;
            if !network_pending {
                return;
            }
        }
        let native = identity
            .session
            .strip_prefix("alfonso:")
            .unwrap_or(&identity.session);
        let hint = self
            .initiators
            .lock()
            .expect("session initiators poisoned")
            .get(native)
            .cloned();
        let (class, agent) = hint.unwrap_or_else(|| {
            match store
                .get_task_by_session(native)
                .ok()
                .flatten()
                .or_else(|| store.get_task(native).ok().flatten())
            {
                Some(task) => (
                    "worker",
                    task.parent_session_id
                        .as_deref()
                        .and_then(|s| initiating_agent(store, s)),
                ),
                None => ("oneshot", None),
            }
        });
        let Some(agent) = agent else {
            *self
                .unattributed
                .lock()
                .expect("session counters poisoned")
                .entry(class)
                .or_default() += 1;
            self.registered
                .lock()
                .expect("session registrations poisoned")
                .insert(reference, Handled::FINAL);
            if class != "oneshot" {
                tracing::warn!(class, session = %identity.session, "Entorhinal session registration has no initiating agent");
            }
            return;
        };
        // A plan's reach wins; a session that declares its tools inline
        // reports theirs; any other session is one core cannot judge.
        let planned = self
            .planned
            .lock()
            .expect("session plans poisoned")
            .get(&reference)
            .copied();
        let network = planned
            .or_else(|| {
                self.declared
                    .lock()
                    .expect("session networks poisoned")
                    .get(native)
                    .copied()
            })
            .unwrap_or(Network::Unknown);
        let request =
            Registration::worker(runner, &agent, &identity.harness, &root, &identity.session)
                .with_network(network, advertised.network);
        let handled = Handled {
            network: request.network.is_some(),
        };
        if register_broca(service, &request).await {
            self.registered
                .lock()
                .expect("session registrations poisoned")
                .insert(reference, handled);
            // Short-lived sessions have no task row, so remember the
            // registration for the session sync to end once their run is over.
            crate::entorhinal_session_sync::record_placed_registration(
                store,
                class,
                &identity.session,
                crate::relay_custody::now_ms(),
                &prefrontal_core::manager::substrate::WorkerPlacement::new(
                    runner,
                    Some(&identity.harness),
                ),
            );
        }
    }
}

#[cfg(test)]
#[path = "entorhinal_sessions/hub_samples_tests.rs"]
pub mod hub_samples;

#[cfg(test)]
mod tests {
    #[test]
    fn broca_turn_system_heads_are_terminal_for_session_sync() {
        use crate::broca_turn_system_samples as samples;
        for revision in samples::REVISIONS {
            for name in samples::HEADS {
                let head = samples::reply(revision, name);
                assert!(
                    super::broca_head_finished(&head).is_ok(),
                    "{revision}/{name}"
                );
                assert!(
                    super::session_released(&head).is_none(),
                    "{revision}/{name}"
                );
            }
        }
    }

    #[test]
    fn broca_0_7_error_and_completed_heads_are_terminal_for_session_sync() {
        for name in [
            "session.head.completed.json",
            "session.head.error.fractional.json",
            "session.head.error.missing-delay.json",
        ] {
            let mut head = crate::broca_0_7_samples::reply(name);
            assert!(super::broca_head_finished(&head).is_ok(), "{name}");
            assert!(super::session_released(&head).is_none());
            head["last_run_state"]["state"] = serde_json::json!("active");
            assert_eq!(
                super::broca_head_finished(&head).unwrap_err().code,
                "session_not_finished"
            );
        }
    }

    use super::*;
    use std::sync::Mutex;

    const AGENT: &str = "agent_0123456789abcdef";
    /// An Entorhinal that serves session ends but predates session network.
    const NO_NETWORK: Advertised = Advertised { network: false };

    #[tokio::test]
    async fn runner_head_registration_keeps_the_native_opencode_binding_and_runner() {
        struct HostedHeadService {
            registrations: Mutex<Vec<Value>>,
        }
        #[async_trait::async_trait]
        impl SessionService for HostedHeadService {
            async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, ErrorBody> {
                match method {
                    WHERE => Ok(br#"{"result":{"known":true,"status":"held_here","epoch":1,"holder":"local","stale":false}}"#.to_vec()),
                    REGISTER => {
                        self.registrations.lock().unwrap().push(params.clone());
                        let mut reply = params;
                        reply.as_object_mut().unwrap().remove("runner");
                        Ok(serde_json::to_vec(&json!({"result":reply})).unwrap())
                    }
                    _ => panic!("unexpected call {method}"),
                }
            }
        }
        let project_root = prefrontal_test_support::test_absolute_path!("/tmp/project/");
        let binding = prefrontal_core_store::runner_head::RunnerHeadBinding {
            agent_id: AGENT.into(),
            runner_module: "thalamus-harness".into(),
            harness: "opencode".into(),
            native_session: "ses_Example0000000000000000004".into(),
            project_root: project_root.into(),
            model: json!({}),
            plan: json!({}),
            plan_identity: "head-plan".into(),
            host_started_at_ms: Some(1),
            adopted_at_ms: Some(2),
        };
        let service = HostedHeadService {
            registrations: Mutex::new(Vec::new()),
        };
        register_head(&service, &Registration::runner_head(&binding))
            .await
            .unwrap();
        let registrations = service.registrations.lock().unwrap();
        assert_eq!(registrations.len(), 1);
        assert_eq!(
            registrations[0],
            json!({
                "agent_id": AGENT,
                "ref_kind": "opencode-session",
                "ref": "ses_Example0000000000000000004",
                "harness": "opencode",
                "session_id": "ses_Example0000000000000000004",
                "project_root": project_root,
                "runner": "thalamus-harness",
            })
        );
    }

    /// Keep an existing Broca session ID unprefixed so readers do not resolve
    /// it as a separate, empty session.
    #[test]
    fn a_broca_head_registers_the_session_core_sends_on() {
        let binding = |session: &str| prefrontal_core_store::runner_head::RunnerHeadBinding {
            agent_id: AGENT.into(),
            runner_module: "broca".into(),
            harness: "broca".into(),
            native_session: session.into(),
            project_root: "/tmp/project/".into(),
            model: json!({}),
            plan: json!({}),
            plan_identity: "head-plan".into(),
            host_started_at_ms: Some(1),
            adopted_at_ms: Some(2),
        };
        for session in [
            "ses_00000000000000000000000000000006",
            "alfonso:head:agent_x",
        ] {
            let request = Registration::runner_head(&binding(session));
            assert_eq!(request.session_id, session);
            assert_eq!(request.runner.as_deref(), Some("broca"));
            // Broca resolves a move's ref only in the contract's hashed form.
            assert_eq!(
                request.session_ref,
                cortexkit_role_llm_runner::session_ref(
                    &cortexkit_role_llm_runner::SessionIdentity {
                        runner: "broca",
                        harness: "broca",
                        session,
                    }
                )
            );
            // The periodic head sync re-registers through `head`, so it must
            // send the same strings, or it would restore the labelled copy or
            // the raw reference.
            let synced = Registration::head(AGENT, "broca", "/tmp/project/", session);
            assert_eq!(synced.session_id, session);
            assert_eq!(synced.session_ref, request.session_ref);
        }
        // The first 16 SHA-256 bytes of the canonical runner/session identity
        // pin the format independently of the helper being tested.
        assert_eq!(
            Registration::head(
                AGENT,
                "broca",
                "/tmp/project/",
                "ses_00000000000000000000000000000007"
            )
            .session_ref,
            "44544e98aed07da4c44f332d955163b4"
        );
        // OpenCode keeps its native reference even when hosted by a runner.
        assert_eq!(
            Registration::head(AGENT, "opencode", "/tmp/project/", "ses_x").session_ref,
            "ses_x"
        );
    }

    #[tokio::test]
    async fn head_registration_refuses_broad_roots_before_claim_or_write() {
        struct NoCalls;
        #[async_trait::async_trait]
        impl SessionService for NoCalls {
            async fn call(&self, _: &str, _: Value) -> Result<Vec<u8>, ErrorBody> {
                panic!("refused head must not call the session service")
            }
        }
        let home = std::env::var("HOME").unwrap();
        for root in ["/", home.as_str(), ""] {
            let request = Registration::head(AGENT, "opencode", root, "head");
            assert_eq!(
                register_head(&NoCalls, &request).await.unwrap_err().code,
                "project_root_too_broad"
            );
            assert_eq!(
                register(&NoCalls, &request).await.unwrap_err().code,
                "project_root_too_broad"
            );
        }
    }
    fn legacy_vectors() -> Value {
        serde_json::from_str(include_str!(
            "../../../test-vectors/entorhinal-sessions-v1/session-ref-v1.json"
        ))
        .unwrap()
    }

    #[test]
    fn broca_session_ref_uses_the_runner_and_not_the_bind_root() {
        // The deprecated folder-based vectors name the references stored
        // before the runner-based one; core only derives them to read those.
        for case in legacy_vectors()["cases"].as_array().unwrap() {
            let harness = case["bind"]["harness"].as_str().unwrap();
            let root = case["bind"]["project_root"].as_str().unwrap();
            let session = case["bind"]["session"].as_str().unwrap();
            assert_eq!(
                crate::session_ref::legacy(harness, root, session),
                case["session_ref"].as_str().unwrap(),
                "root={root}"
            );
        }
        // A registration carries the runner-based reference, and the bind root
        // still rides as its own field: Entorhinal lists and ends bindings by it.
        let request = Registration::broca(
            AGENT,
            "broca",
            prefrontal_test_support::test_absolute_path!("/tmp/project/"),
            "s1",
        );
        assert_eq!(
            request.session_ref,
            crate::session_ref::broca("broca", "s1"),
            "a folder spelling never splits one session's reference"
        );
        assert_eq!(
            request.project_root,
            prefrontal_test_support::test_absolute_path!("/tmp/project/")
        );
        assert_ne!(
            request.session_ref,
            crate::session_ref::legacy(
                "broca",
                prefrontal_test_support::test_absolute_path!("/tmp/project/"),
                "s1"
            )
        );
    }

    #[test]
    fn a_head_reporting_its_session_released_still_reads_as_a_finished_binding() {
        let mut head: Value = serde_json::from_str(include_str!(
            "../../../test-vectors/broca-session-head-v1/session_head.json"
        ))
        .unwrap();
        assert_eq!(session_released(&head), None);
        // A runner that released the session adds `released` while it deletes;
        // `last_run_state` keeps reporting the run as it stands.
        head["released"] =
            json!({"at_ms": 1_790_000_100_000u64, "delete_after_ms": 1_790_086_400_000u64});
        assert_eq!(
            session_released(&head),
            Some(SessionReleased {
                at_ms: 1_790_000_100_000,
                delete_after_ms: 1_790_086_400_000,
            })
        );
        broca_head_finished(&head).expect("the terminal last run still proves the log frozen");
        // A malformed record never makes the head unreadable.
        head["released"] = json!({"at_ms": "yesterday"});
        assert_eq!(session_released(&head), None);
        broca_head_finished(&head).expect("the terminal last run still proves the log frozen");
    }

    #[test]
    fn a_send_to_a_released_name_may_be_sent_again() {
        // The runner answers this to a send while a release deletion is
        // pending. The runner contract lists `session_released` as retryable
        // with the same request, and core follows the contract's code list
        // rather than its own, so the refused send is not terminal.
        let error = crate::llm_runner_consumer::mapped_module_error_for_tests(
            "session.send",
            ErrorBody {
                code: "session_released".into(),
                message: "deletion pending".into(),
                detail: Some(json!({"delete_after_ms": 1_790_086_400_000u64})),
            },
        );
        assert!(!crate::llm_runner_consumer::is_permanent_send_refusal(
            &error
        ));
    }

    #[derive(Deserialize)]
    struct ServedCase<'a> {
        #[serde(borrow)]
        request: &'a serde_json::value::RawValue,
        #[serde(borrow)]
        reply: &'a serde_json::value::RawValue,
    }

    fn native_registration_wire(wire: &str) -> std::borrow::Cow<'_, str> {
        if cfg!(windows) {
            wire.replacen(r#""project_root":"/"#, r#""project_root":"C:/"#, 1)
                .into()
        } else {
            wire.into()
        }
    }

    fn native_registration_fixture(mut request: Registration) -> Registration {
        // The recorded examples use synthetic Unix roots. Keep the original
        // wire-byte checks and add only the drive for the live client call.
        if cfg!(windows) && request.project_root.starts_with('/') {
            request.project_root.insert_str(0, "C:");
        }
        request
    }

    struct ServedService<'a>(&'a ServedCase<'a>);
    #[async_trait::async_trait]
    impl SessionService for ServedService<'_> {
        async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, ErrorBody> {
            let request: Value = serde_json::from_str(self.0.request.get()).unwrap();
            if method == REGISTER && request["method"] == WHERE {
                return Ok(serde_json::to_vec(&json!({"result":params})).unwrap());
            }
            if method == WHERE && request["method"] == REGISTER {
                return Ok(
                    br#"{"result":{"known":true,"status":"held_here","epoch":1,"holder":"local","stale":false}}"#
                        .to_vec(),
                );
            }
            assert_eq!(method, request["method"]);
            if request["params"].get("unexpected").is_none() {
                assert_eq!(
                    request_bytes(method, params),
                    native_registration_wire(self.0.request.get()).as_bytes()
                );
            }
            let reply: Value = serde_json::from_str(self.0.reply.get()).unwrap();
            if reply.get("code").is_some() {
                Err(serde_json::from_str(self.0.reply.get()).unwrap())
            } else {
                Ok(native_registration_wire(self.0.reply.get())
                    .as_bytes()
                    .to_vec())
            }
        }
    }

    #[tokio::test]
    async fn served_entorhinal_registration_bytes_and_named_refusals_are_pinned() {
        let cases: Vec<ServedCase<'_>> = serde_json::from_str(include_str!(
            "../../../test-vectors/agent-sessions-v1/register-session.json"
        ))
        .unwrap();
        let mut held_elsewhere = 0;
        for case in cases {
            let wire: Value = serde_json::from_str(case.request.get()).unwrap();
            assert_eq!(
                request_bytes(REGISTER, wire["params"].clone()),
                case.request.get().as_bytes()
            );
            let request: Registration = serde_json::from_value(wire["params"].clone()).unwrap();
            let service = ServedService(&case);
            let reply: Value = serde_json::from_str(case.reply.get()).unwrap();
            match reply["code"].as_str() {
                None => {
                    assert_eq!(
                        request_bytes(REGISTER, request.params()),
                        case.request.get().as_bytes()
                    );
                    register_head(&service, &native_registration_fixture(request))
                        .await
                        .unwrap();
                }
                Some(code) => {
                    let request = native_registration_fixture(request);
                    let error = register_head(&service, &request).await.unwrap_err();
                    if code == "held_elsewhere" {
                        held_elsewhere += 1;
                        assert_eq!(error.code, "agent_held_elsewhere");
                        assert_eq!(
                            error.detail,
                            Some(json!({
                                "epoch": 1,
                                "holder": "22222222222222222222222222222222",
                                "holder_name": "Other machine"
                            }))
                        );
                    } else {
                        assert_eq!(error.code, "agent_claim_unavailable");
                        assert_eq!(error.detail.as_ref().unwrap()["cause"], code);
                        assert_eq!(
                            error.detail.as_ref().unwrap()["upstream_detail"],
                            reply["detail"]
                        );
                    }
                    assert!(error.message.contains(code));
                    assert!(!register_broca(&service, &request).await);
                }
            }
        }
        assert_eq!(held_elsewhere, 1);
    }

    #[tokio::test]
    async fn served_entorhinal_where_bytes_and_ownership_verdicts_are_pinned() {
        let [unread, missing]: [ServedCase<'_>; 2] = serde_json::from_str(include_str!(
            "../../../test-vectors/agent-sessions-v1/where.json"
        ))
        .unwrap();
        for (case, cause) in [(unread, "claim_unknown"), (missing, "unknown_agent")] {
            let wire: Value = serde_json::from_str(case.request.get()).unwrap();
            let agent = wire["params"]["agent_id"].as_str().unwrap();
            let error = check_claim(&ServedService(&case), agent).await.unwrap_err();
            assert_eq!(error.code, "agent_claim_unavailable");
            assert_eq!(error.detail.unwrap()["cause"], cause);
            assert!(error.message.contains(cause));
        }
    }

    #[tokio::test]
    async fn sharing_off_where_sample_accepts_unclaimed_agent_head() {
        let cases: Vec<ServedCase<'_>> = serde_json::from_str(include_str!(
            "../../../test-vectors/agent-sessions-v1/where-sharing-off.json"
        ))
        .unwrap();
        assert_eq!(cases.len(), 1);
        let case = &cases[0];
        let wire: Value = serde_json::from_str(case.request.get()).unwrap();
        let agent = wire["params"]["agent_id"].as_str().unwrap();
        let reply: Value = serde_json::from_str(case.reply.get()).unwrap();
        assert_eq!(reply["result"]["known"], true);
        assert_eq!(reply["result"]["status"], "unclaimed");
        assert_eq!(reply["result"]["epoch"], 0);
        assert_eq!(reply["result"]["holder"], Value::Null);

        let service = ServedService(case);
        check_claim(&service, agent).await.unwrap();
        let request = Registration::head(
            agent,
            "pi",
            prefrontal_test_support::test_absolute_path!("/tmp/project/"),
            "pi-native",
        );
        register_head(&service, &request).await.unwrap();
    }

    struct SharedWhereService {
        request: Value,
        reply: Value,
        calls: Mutex<Vec<String>>,
    }

    #[async_trait::async_trait]
    impl SessionService for SharedWhereService {
        async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, ErrorBody> {
            self.calls.lock().unwrap().push(method.into());
            if method == REGISTER {
                return Ok(serde_json::to_vec(&json!({"result":params})).unwrap());
            }
            assert_eq!(json!({"method":method,"params":params}), self.request);
            Ok(serde_json::to_vec(&self.reply).unwrap())
        }
    }

    #[tokio::test]
    async fn shared_where_handler_samples_reach_head_and_flip_admission() {
        // Expectations describe core's admission decisions, not a second decoder.
        let samples = [
            (
                include_str!("../../../test-vectors/agent-identity-where-v1/where.json"),
                vec![
                    Some(("agent_claim_unavailable", "claim_unknown")),
                    None,
                    Some(("agent_held_elsewhere", "")),
                    Some(("agent_claim_unavailable", "unknown_agent")),
                ],
                None,
            ),
            (
                include_str!(
                    "../../../test-vectors/agent-identity-where-v1/where-sharing-off.json"
                ),
                vec![None],
                None,
            ),
            (
                include_str!(
                    "../../../test-vectors/agent-identity-where-v1/where-moving-source.json"
                ),
                vec![None],
                Some(("source", "published")),
            ),
            (
                include_str!(
                    "../../../test-vectors/agent-identity-where-v1/where-moving-receiver.json"
                ),
                vec![None],
                Some(("receiver", "claimed")),
            ),
        ];
        for (bytes, expected_heads, moving) in samples {
            let cases: Vec<Value> = serde_json::from_str(bytes).unwrap();
            assert_eq!(cases.len(), expected_heads.len());
            for (case, expected_head) in cases.into_iter().zip(expected_heads) {
                // New reply members must not hide a usable ownership observation.
                for extra in [false, true] {
                    let mut reply = case["reply"].clone();
                    if extra {
                        if let Some(object) = reply.get_mut("result").and_then(Value::as_object_mut)
                        {
                            object.insert("future_member".into(), json!({"opaque":null}));
                        }
                    }
                    let agent = case["request"]["params"]["agent_id"].as_str().unwrap();
                    let service = SharedWhereService {
                        request: case["request"].clone(),
                        reply,
                        calls: Mutex::new(Vec::new()),
                    };
                    let result = register_head(
                        &service,
                        &Registration::head(
                            agent,
                            "pi",
                            prefrontal_test_support::test_absolute_path!("/tmp/project/"),
                            "pi-native",
                        ),
                    )
                    .await;
                    if let Some((code, cause)) = expected_head {
                        let error = result.unwrap_err();
                        assert_eq!(error.code, code);
                        if !cause.is_empty() {
                            assert_eq!(error.detail.unwrap()["cause"], cause);
                        } else {
                            assert_eq!(
                                error.detail.unwrap(),
                                json!({"holder":"2222222222222222","epoch":1})
                            );
                        }
                        assert_eq!(*service.calls.lock().unwrap(), [WHERE]);
                    } else {
                        result.unwrap();
                        assert_eq!(*service.calls.lock().unwrap(), [WHERE, REGISTER]);
                    }
                    let flip = check_not_moving(&service, agent).await;
                    if let Some((side, step)) = moving {
                        let error = flip.unwrap_err();
                        assert_eq!(error.code, "agent_moving");
                        assert_eq!(
                            error.detail.unwrap()["moving"],
                            json!({"side":side,"step":step})
                        );
                    } else if agent == "agent_00000000000003e8" {
                        let error = flip.unwrap_err();
                        assert_eq!(error.code, "agent_claim_unavailable");
                        assert_eq!(error.detail.unwrap()["cause"], "unknown_agent");
                    } else {
                        flip.unwrap();
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn shared_where_refusals_preserve_code_message_and_detail() {
        use cortexkit_agent_identity::RefusalCode;

        for (code, wire) in [
            (RefusalCode::UnknownAgent, "unknown_agent"),
            (RefusalCode::Gone, "gone"),
            (RefusalCode::ClaimIntegrityFailed, "claim_integrity_failed"),
            (RefusalCode::StoreCorrupt, "store_corrupt"),
            (
                RefusalCode::Other("future_refusal".into()),
                "future_refusal",
            ),
        ] {
            assert_eq!(RefusalCode::from(wire.to_owned()), code);
            let service = SharedWhereService {
                request: json!({"method":WHERE,"params":{"agent_id":AGENT}}),
                reply: json!({"code":wire,"message":"handler explanation","detail":{"reason":"deleted","at":700},"future_member":true}),
                calls: Mutex::new(Vec::new()),
            };
            for error in [
                register_head(
                    &service,
                    &Registration::head(
                        AGENT,
                        "pi",
                        prefrontal_test_support::test_absolute_path!("/tmp/project/"),
                        "pi-native",
                    ),
                )
                .await
                .unwrap_err(),
                check_not_moving(&service, AGENT).await.unwrap_err(),
            ] {
                assert_eq!(error.code, "agent_claim_unavailable");
                assert!(error.message.contains("handler explanation"));
                assert_eq!(
                    error.detail.unwrap(),
                    json!({"agent_id":AGENT,"cause":wire,"upstream_detail":{"reason":"deleted","at":700}})
                );
            }
            assert_eq!(*service.calls.lock().unwrap(), [WHERE, WHERE]);
        }
    }

    #[tokio::test]
    async fn shared_where_unreadable_observations_never_register_or_flip() {
        let valid =
            json!({"known":true,"status":"unclaimed","epoch":0,"holder":null,"stale":false});
        let mut malformed = Vec::new();
        for field in ["known", "status", "epoch", "stale"] {
            let mut verdict = valid.clone();
            verdict.as_object_mut().unwrap().remove(field);
            malformed.push(verdict);
        }
        for (field, value) in [
            ("epoch", json!(-1)),
            ("epoch", json!(u64::MAX)),
            ("moving", Value::Null),
            ("moving", json!({"side":"source","step":"published"})),
        ] {
            let mut verdict = valid.clone();
            verdict[field] = value;
            malformed.push(verdict);
        }
        for verdict in malformed {
            let service = SharedWhereService {
                request: json!({"method":WHERE,"params":{"agent_id":AGENT}}),
                reply: json!({"result":verdict}),
                calls: Mutex::new(Vec::new()),
            };
            for error in [
                register_head(
                    &service,
                    &Registration::head(
                        AGENT,
                        "pi",
                        prefrontal_test_support::test_absolute_path!("/tmp/project/"),
                        "pi-native",
                    ),
                )
                .await
                .unwrap_err(),
                check_not_moving(&service, AGENT).await.unwrap_err(),
            ] {
                assert_eq!(error.code, "agent_claim_unavailable");
                assert_eq!(error.detail.unwrap()["cause"], "invalid_reply");
            }
            assert_eq!(*service.calls.lock().unwrap(), [WHERE, WHERE]);
        }
    }

    #[test]
    fn official_entorhinal_fixture_sha256_pins_match() {
        use sha2::{Digest, Sha256};
        for (bytes, expected) in [
            (
                include_bytes!("../../../test-vectors/agent-sessions-v1/SHA256SUMS").as_slice(),
                "3f50654541af4437e32c50d11afbada7348f94748dfa18ce84c8d9ca15ab841c",
            ),
            (
                include_bytes!("../../../test-vectors/agent-sessions-v1/register-session.json")
                    .as_slice(),
                "b1eb60af93d2252c30545aa23a5d4570c79de995ac6523a4cf97b1ac3d94558f",
            ),
            (
                include_bytes!("../../../test-vectors/agent-sessions-v1/where.json").as_slice(),
                "bcc379bef7a92c12113ca7dcd8bcc289c952dc0611b61b0f285440c288835a9e",
            ),
            (
                include_bytes!("../../../test-vectors/agent-sessions-v1/where-sharing-off.json")
                    .as_slice(),
                "0b8fe82664439e2eb38e0816f900c08f7822bdfe29373a77579cfbbd080c6b63",
            ),
            (
                include_bytes!("../../../test-vectors/agent-sessions-v1/for-session.json")
                    .as_slice(),
                "dd41914934a9b85b35670a815bef17de84752d8da7d05a1bf8833f3edbd1996b",
            ),
            (
                include_bytes!("../../../test-vectors/agent-sessions-v1/session-for-ref.json")
                    .as_slice(),
                "3e9e99950c167a2b2c5b3315fca35d353f50bc29e8ad93afe616c15e7cb703f6",
            ),
            (
                include_bytes!("../../../test-vectors/entorhinal-sessions-v1/session-ref-v1.json")
                    .as_slice(),
                "c2a4ec40464ad6a90516a29d86000ec749d33cf8a9a36bc10e67c5b74efc321e",
            ),
            (
                include_bytes!("../../../test-vectors/agent-sessions-v1/end-session.json")
                    .as_slice(),
                "7d03afb09ac7a666435b4f0e6d4c47ee5a9219ad0d222c7e7ff7eccad830aff1",
            ),
            (
                include_bytes!(
                    "../../../test-vectors/agent-sessions-v1/register-session-runner.json"
                )
                .as_slice(),
                "d339d3fb4f05b87b05a779be0a3898cc43f58a2f32ae45bfc7fa17216321745d",
            ),
        ] {
            assert_eq!(format!("{:x}", Sha256::digest(bytes)), expected);
        }
    }

    #[tokio::test]
    async fn flip_admission_reads_moving_independently_of_status_and_side() {
        for status in ["unclaimed", "held_here", "held_elsewhere", "future-state"] {
            let mut service = Service::new(status, 1, json!("local"));
            service.verdict["moving"] = json!({"cut_id":"cut-future","peer":"other","side":"future-side","step":"future-step","extra":true});
            service.verdict["extra"] = json!(true);
            let error = check_not_moving(&service, AGENT).await.unwrap_err();
            assert_eq!(error.code, "agent_moving");
            assert_eq!(
                error.detail.unwrap()["moving"],
                json!({"side":"future-side","step":"future-step"})
            );
        }
    }

    struct Service {
        calls: Mutex<Vec<(String, Value)>>,
        verdict: Value,
        refusal: Option<&'static str>,
        registration_refusal: Option<&'static str>,
    }
    impl Service {
        fn new(status: &str, epoch: u64, holder: Value) -> Self {
            Self {
                calls: Mutex::new(Vec::new()),
                verdict: json!({"known":true,"status":status,"epoch":epoch,"holder":holder,"stale":true}),
                refusal: None,
                registration_refusal: None,
            }
        }
    }
    #[async_trait::async_trait]
    impl SessionService for Service {
        async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, ErrorBody> {
            self.calls
                .lock()
                .unwrap()
                .push((method.into(), params.clone()));
            assert!(
                matches!(method, WHERE | REGISTER),
                "no engram claim.read allowed"
            );
            if let Some(code) = self.refusal.or(if method == REGISTER {
                self.registration_refusal
            } else {
                None
            }) {
                return Err(ErrorBody {
                    code: code.into(),
                    message: "named refusal".into(),
                    detail: Some(json!({"why":"fixture"})),
                });
            }
            Ok(serde_json::to_vec(
                &json!({"result":if method == WHERE { self.verdict.clone() } else { params }}),
            )
            .unwrap())
        }
    }

    #[tokio::test]
    async fn entorhinal_head_fence_precedes_exact_registration_without_engram() {
        for (status, epoch, holder) in [
            ("unclaimed", 0, Value::Null),
            ("held_here", 3, json!("local")),
        ] {
            let service = Service::new(status, epoch, holder);
            let request = Registration::head(
                AGENT,
                "pi",
                prefrontal_test_support::test_absolute_path!("/tmp/project/"),
                "pi-native",
            );
            register_head(&service, &request).await.unwrap();
            let calls = service.calls.lock().unwrap();
            assert_eq!(calls.len(), 2);
            assert_eq!(calls[0], (WHERE.into(), json!({"agent_id":AGENT})));
            assert_eq!(
                calls[1],
                (
                    REGISTER.into(),
                    json!({"agent_id":AGENT,"harness":"pi","ref_kind":"pi-session","ref":"pi-native","session_id":"pi-native","project_root":prefrontal_test_support::test_absolute_path!("/tmp/project/")})
                )
            );
        }
    }

    #[tokio::test]
    async fn entorhinal_head_refuses_elsewhere_and_unknown_before_registration() {
        let service = Service::new("held_elsewhere", 2, json!("other"));
        let request = Registration::head(
            AGENT,
            "pi",
            prefrontal_test_support::test_absolute_path!("/tmp/project/"),
            "pi-native",
        );
        let error = register_head(&service, &request).await.unwrap_err();
        assert_eq!(error.code, "agent_held_elsewhere");
        assert_eq!(error.detail.unwrap(), json!({"holder":"other","epoch":2}));
        assert_eq!(service.calls.lock().unwrap().len(), 1);
        for verdict in [
            json!({"known":false,"status":"unclaimed","epoch":0,"holder":null,"stale":false}),
            json!({"known":true,"status":"held_here","epoch":0,"holder":null,"stale":false}),
            json!({"known":true,"status":"future","epoch":0,"holder":null,"stale":false}),
            json!({}),
        ] {
            let service = Service {
                verdict,
                ..Service::new("", 0, Value::Null)
            };
            assert_eq!(
                register_head(&service, &request).await.unwrap_err().code,
                "agent_claim_unavailable"
            );
            assert_eq!(service.calls.lock().unwrap().len(), 1);
        }
    }

    #[tokio::test]
    async fn entorhinal_refusals_fail_heads_closed_but_not_broca() {
        for code in [
            "caller_forbidden",
            "orchestrator_unbound",
            "claim_integrity_failed",
            "transport_failure",
            "timeout",
        ] {
            let service = Service {
                refusal: Some(code),
                ..Service::new("unclaimed", 0, Value::Null)
            };
            let request = Registration::broca(
                AGENT,
                "broca",
                prefrontal_test_support::test_absolute_path!("/tmp/project/"),
                "alfonso:bg_test",
            );
            let error = register_head(&service, &request).await.unwrap_err();
            assert_eq!(error.code, "agent_claim_unavailable");
            assert_eq!(error.detail.unwrap()["cause"], code);
            let before = broca_registration_failures();
            assert!(!register_broca(&service, &request).await);
            assert!(broca_registration_failures() > before);
        }
    }

    #[tokio::test]
    async fn head_registration_ownership_race_retains_named_elsewhere_refusal() {
        let service = Service {
            registration_refusal: Some("held_elsewhere"),
            ..Service::new("held_here", 2, json!("local"))
        };
        let error = register_head(
            &service,
            &Registration::head(
                AGENT,
                "pi",
                prefrontal_test_support::test_absolute_path!("/tmp/project/"),
                "pi-native",
            ),
        )
        .await
        .unwrap_err();
        assert_eq!(error.code, "agent_held_elsewhere");
        assert_eq!(service.calls.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn revived_worker_send_registers_by_recorded_session_not_task_id() {
        use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};
        let scratch = ScratchDir::new("entorhinal-revived-send");
        let store = open_migrated_for_tests(&dev_descriptor(
            "entorhinal-revived-send",
            scratch.path().join("store.sqlite").to_string_lossy(),
        ))
        .unwrap();
        prefrontal_core_store::agent_details_fixtures::seed(&store).unwrap();
        prefrontal_core_store::agent_details_fixtures::seed_revived(&store).unwrap();
        let fresh = "bg_revived-context-revival-run-sid-before-2";
        let identity = crate::llm_runner_consumer::bind_identity(
            std::path::Path::new(prefrontal_test_support::test_absolute_path!("/fixture")),
            fresh,
        );
        let sessions = BrocaRegistrations::default();
        let service = Service::new("held_here", 1, json!("local"));
        sessions
            .before_send_using(
                Some(&store),
                &identity,
                std::path::Path::new(prefrontal_test_support::test_absolute_path!("/fixture")),
                &service,
                NO_NETWORK,
                None,
            )
            .await;
        let calls = service.calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, REGISTER);
        assert_eq!(calls[0].1["session_id"], format!("alfonso:{fresh}"));
        assert_eq!(calls[0].1["agent_id"], "agent_ffffffff");
        assert!(store
            .agent_work_session_registered(&format!("alfonso:{fresh}"))
            .unwrap());
        assert!(sessions.unattributed_counts().is_empty());
    }

    #[tokio::test]
    async fn broca_send_registers_exact_bind_once_without_a_switch() {
        use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};
        let scratch = ScratchDir::new("entorhinal-broca");
        let store = open_migrated_for_tests(&dev_descriptor(
            "entorhinal-broca",
            scratch.path().join("store.sqlite").to_string_lossy(),
        ))
        .unwrap();
        let sessions = BrocaRegistrations::default();
        sessions.set_initiator("bg_known", "sidekick", Some(AGENT.into()));
        let placement = prefrontal_core::manager::substrate::WorkerPlacement::from_model(
            &json!({"runner":{"module":"broca","harness":"broca-uncapped"}}),
        )
        .unwrap();
        let identity = crate::llm_runner_consumer::worker_bind_identity(
            &placement,
            std::path::Path::new(prefrontal_test_support::test_absolute_path!(
                "/tmp/project/"
            )),
            "bg_known",
        );
        let service = Service::new("held_here", 1, json!("local"));
        for _ in 0..2 {
            sessions
                .before_send_using(
                    Some(&store),
                    &identity,
                    std::path::Path::new(prefrontal_test_support::test_absolute_path!(
                        "/tmp/project/"
                    )),
                    &service,
                    Advertised { network: false },
                    None,
                )
                .await;
        }
        let calls = service.calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, REGISTER);
        assert_eq!(
            calls[0].1["project_root"],
            prefrontal_test_support::test_absolute_path!("/tmp/project/")
        );
        assert_eq!(calls[0].1["harness"], "broca");
        assert_eq!(calls[0].1["session_id"], "alfonso:bg_known");
        assert_eq!(calls[0].1["ref_kind"], "broca-session");
        assert_eq!(calls[0].1["agent_id"], AGENT);
        assert_eq!(calls[0].1["runner"], "broca");
    }

    #[tokio::test]
    async fn unattributed_broca_classes_are_counted_without_guessing_a_project_head() {
        use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};
        let scratch = ScratchDir::new("entorhinal-unattributed");
        let store = open_migrated_for_tests(&dev_descriptor(
            "entorhinal-unattributed",
            scratch.path().join("store.sqlite").to_string_lossy(),
        ))
        .unwrap();
        let sessions = BrocaRegistrations::default();
        let service = Service::new("", 0, Value::Null);
        sessions.set_initiator("unknown-sidekick", "sidekick", None);
        for session in ["unknown-sidekick", "internal-oneshot", "internal-oneshot"] {
            let identity = crate::llm_runner_consumer::bind_identity(
                std::path::Path::new(prefrontal_test_support::test_absolute_path!(
                    "/tmp/project/"
                )),
                session,
            );
            sessions
                .before_send_using(
                    Some(&store),
                    &identity,
                    std::path::Path::new(prefrontal_test_support::test_absolute_path!(
                        "/tmp/project/"
                    )),
                    &service,
                    NO_NETWORK,
                    None,
                )
                .await;
        }
        assert!(service.calls.lock().unwrap().is_empty());
        assert_eq!(
            sessions.unattributed_counts(),
            [("oneshot", 1), ("sidekick", 1)].into()
        );
    }

    #[tokio::test]
    async fn only_registered_short_lived_sessions_are_recorded_for_their_end() {
        use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};
        let scratch = ScratchDir::new("entorhinal-ephemeral-record");
        let store = open_migrated_for_tests(&dev_descriptor(
            "entorhinal-ephemeral-record",
            scratch.path().join("store.sqlite").to_string_lossy(),
        ))
        .unwrap();
        let sessions = BrocaRegistrations::default();
        sessions.set_initiator("sidekick-attributed", "sidekick", Some(AGENT.into()));
        sessions.set_initiator("gather-unattributed", "gather", None);
        sessions.set_initiator("worker-hinted", "worker", Some(AGENT.into()));
        let service = Service::new("held_here", 1, json!("local"));
        for session in [
            "sidekick-attributed",
            "gather-unattributed",
            "worker-hinted",
            "oneshot-plain",
        ] {
            let identity = crate::llm_runner_consumer::bind_identity(
                std::path::Path::new(prefrontal_test_support::test_absolute_path!(
                    "/tmp/project/"
                )),
                session,
            );
            sessions
                .before_send_using(
                    Some(&store),
                    &identity,
                    std::path::Path::new(prefrontal_test_support::test_absolute_path!(
                        "/tmp/project/"
                    )),
                    &service,
                    NO_NETWORK,
                    None,
                )
                .await;
        }
        let recorded: Vec<_> = [
            "sidekick-attributed",
            "gather-unattributed",
            "worker-hinted",
            "oneshot-plain",
        ]
        .into_iter()
        .filter(|session| {
            store
                .entorhinal_ephemeral_record(&format!("alfonso:{session}"))
                .unwrap()
                .is_some()
        })
        .collect();
        assert_eq!(
            recorded,
            ["sidekick-attributed"],
            "unattributed and one-shot sessions are never registered; workers end by task state"
        );
    }

    #[test]
    fn hosting_runner_names_broca_only() {
        assert_eq!(hosting_runner("broca"), Some("broca"));
        for harness in ["pi", "opencode", "claude-code", "runner"] {
            assert_eq!(hosting_runner(harness), None, "{harness}");
            assert_eq!(
                Registration::head(
                    AGENT,
                    harness,
                    prefrontal_test_support::test_absolute_path!("/tmp/project/"),
                    "s"
                )
                .runner,
                None
            );
        }
        assert_eq!(
            Registration::broca(
                AGENT,
                "broca",
                prefrontal_test_support::test_absolute_path!("/tmp/project/"),
                "alfonso:bg_x"
            )
            .runner
            .as_deref(),
            Some("broca")
        );
    }

    #[tokio::test]
    async fn served_runner_registration_bytes_are_pinned() {
        let cases: Vec<ServedCase<'_>> = serde_json::from_str(include_str!(
            "../../../test-vectors/agent-sessions-v1/register-session-runner.json"
        ))
        .unwrap();
        assert_eq!(cases.len(), 1);
        let case = &cases[0];
        let wire: Value = serde_json::from_str(case.request.get()).unwrap();
        let params = &wire["params"];
        // The sample's reference is a fixed value, so build the request from
        // core's constructor and substitute only that reference.
        let request = Registration {
            session_ref: params["ref"].as_str().unwrap().into(),
            ..Registration::broca(
                params["agent_id"].as_str().unwrap(),
                "broca",
                params["project_root"].as_str().unwrap(),
                params["session_id"].as_str().unwrap(),
            )
        };
        assert_eq!(
            request_bytes(REGISTER, request.params()),
            case.request.get().as_bytes()
        );
        // The reply never echoes the runner and still acknowledges the binding.
        let reply: Value = serde_json::from_str(case.reply.get()).unwrap();
        assert!(reply["result"].get("runner").is_none());
        register(&ServedService(case), &native_registration_fixture(request))
            .await
            .unwrap();
    }

    #[derive(Default)]
    struct RoleService {
        catalog: Option<subc_client_rs::CatalogList>,
        calls: Mutex<Vec<Vec<u8>>>,
        refusals: Mutex<std::collections::VecDeque<ErrorBody>>,
    }

    #[async_trait::async_trait]
    impl SessionService for RoleService {
        async fn session_role_advertised(&self) -> bool {
            self.catalog.as_ref().is_some_and(session_role_advertised)
        }

        async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, ErrorBody> {
            assert_eq!(method, REGISTER);
            self.calls
                .lock()
                .unwrap()
                .push(request_bytes(method, params.clone()));
            if let Some(error) = self.refusals.lock().unwrap().pop_front() {
                return Err(error);
            }
            Ok(serde_json::to_vec(&json!({"result": params})).unwrap())
        }
    }

    fn role_catalog(module_id: &str, provides: &[&str]) -> subc_client_rs::CatalogList {
        let mut entry = subc_control::CatalogEntry::new(module_id, vec![], vec![]);
        entry.capabilities = Some(subc_protocol::manifest::CapabilityDeclarations {
            provides: provides.iter().map(|cap| (*cap).into()).collect(),
            requires: vec![],
            must_never_reach: vec![],
        });
        subc_client_rs::CatalogList {
            generation: 1,
            modules: vec![entry],
            subc_ops: vec![],
        }
    }

    #[tokio::test]
    async fn delegated_registration_and_reregistration_match_the_served_role_sample() {
        let cases: Vec<ServedCase<'_>> = serde_json::from_str(include_str!(
            "../../../test-vectors/agent-sessions-v1/register-session-delegated.json"
        ))
        .unwrap();
        let case = &cases[0];
        let wire: Value = serde_json::from_str(case.request.get()).unwrap();
        let params = &wire["params"];
        let request = Registration {
            // Use the fixture's fixed session reference for the byte comparison.
            session_ref: params["ref"].as_str().unwrap().into(),
            ..Registration::broca(
                params["agent_id"].as_str().unwrap(),
                "broca",
                params["project_root"].as_str().unwrap(),
                params["session_id"].as_str().unwrap(),
            )
        };
        let service = RoleService {
            catalog: Some(role_catalog(
                "entorhinal",
                &["agent.sessions", "agent-session-role/v1"],
            )),
            ..RoleService::default()
        };
        let request = native_registration_fixture(request);
        register(&service, &request).await.unwrap();
        register(&service, &request).await.unwrap();
        let calls = service.calls.lock().unwrap();
        assert_eq!(calls.len(), 2);
        for call in calls.iter() {
            assert_eq!(
                call,
                native_registration_wire(case.request.get()).as_bytes()
            );
        }
    }

    #[tokio::test]
    async fn delegated_role_needs_entorhinal_role_capability_and_heads_never_send_it() {
        let delegated = Registration::broca(
            AGENT,
            "broca",
            prefrontal_test_support::test_absolute_path!("/tmp/project/"),
            "delegated",
        );
        let head = Registration::head(
            AGENT,
            "broca",
            prefrontal_test_support::test_absolute_path!("/tmp/project/"),
            "head",
        );
        for (request, catalog) in [
            (&delegated, None),
            (
                &delegated,
                Some(role_catalog("entorhinal", &["agent.sessions"])),
            ),
            (
                &delegated,
                Some(role_catalog("other", &["agent-session-role/v1"])),
            ),
            (
                &head,
                Some(role_catalog("entorhinal", &["agent-session-role/v1"])),
            ),
        ] {
            let service = RoleService {
                catalog,
                ..RoleService::default()
            };
            register(&service, request).await.unwrap();
            assert_eq!(
                *service.calls.lock().unwrap(),
                [request_bytes(REGISTER, request.params())]
            );
        }
        // Entorhinal's real manifest declares the role capability without any
        // `agent.sessions` capability; that alone must send the role.
        let service = RoleService {
            catalog: Some(role_catalog("entorhinal", &["agent-session-role/v1"])),
            ..RoleService::default()
        };
        register(&service, &delegated).await.unwrap();
        let mut with_role = delegated.params();
        with_role["role"] = json!("delegated");
        assert_eq!(
            *service.calls.lock().unwrap(),
            [request_bytes(REGISTER, with_role)]
        );
    }

    #[tokio::test]
    async fn delegated_role_retries_only_role_refusals_once_without_the_field() {
        let cases: Vec<ServedCase<'_>> = serde_json::from_str(include_str!(
            "../../../test-vectors/agent-sessions-v1/register-session-unknown-role.json"
        ))
        .unwrap();
        let unknown_value: ErrorBody = serde_json::from_str(cases[0].reply.get()).unwrap();
        let unknown_field = ErrorBody::new(
            "invalid_request",
            "unknown field `role`, expected one of `agent_id`, `ref_kind`, `ref`, `harness`, `session_id`, `project_root`, `runner`, `network`",
        );
        let detailed = ErrorBody {
            code: "invalid_request".into(),
            message: "unrecognized field".into(),
            detail: Some(json!({"field":"role"})),
        };
        let unrelated =
            ErrorBody::new("invalid_request", "unknown field `network`, expected `ref`");
        let wrong_code = ErrorBody::new("denied", "role must be head or delegated");
        let request = Registration::broca(
            AGENT,
            "broca",
            prefrontal_test_support::test_absolute_path!("/tmp/project/"),
            "delegated",
        )
        .with_network(Network::Yes, true);
        let plain = request_bytes(REGISTER, request.params());
        let mut params = request.params();
        params["role"] = json!("delegated");
        let with_role = request_bytes(REGISTER, params);

        for (refusals, retries, succeeds) in [
            (vec![unknown_value], false, false),
            (vec![unknown_field.clone()], true, true),
            (vec![detailed], true, true),
            (vec![unknown_field.clone(), unknown_field], true, false),
            (vec![unrelated], false, false),
            (vec![wrong_code], false, false),
        ] {
            let service = RoleService {
                catalog: Some(role_catalog(
                    "entorhinal",
                    &["agent.sessions", "agent-session-role/v1"],
                )),
                refusals: Mutex::new(refusals.into()),
                ..RoleService::default()
            };
            let result = register(&service, &request).await;
            assert_eq!(result.is_ok(), succeeds, "{result:?}");
            let calls = service.calls.lock().unwrap();
            if retries {
                assert_eq!(*calls, [with_role.clone(), plain.clone()]);
            } else {
                assert_eq!(*calls, [with_role.clone()]);
            }
        }
    }

    #[tokio::test]
    async fn served_end_session_bytes_and_replies_are_pinned_by_name() {
        let cases: Vec<ServedCase<'_>> = serde_json::from_str(include_str!(
            "../../../test-vectors/agent-sessions-v1/end-session.json"
        ))
        .unwrap();
        let expected = [
            // found
            EndOutcome::Ended { ended_at_ms: 700 },
            // repeat: the same first end time
            EndOutcome::Ended { ended_at_ms: 700 },
            // {found: false}
            EndOutcome::NotFound,
            // runner_mismatch names the recorded runner
            EndOutcome::RunnerMismatch {
                recorded_runner: Some("broca".into()),
            },
        ];
        assert_eq!(cases.len(), expected.len());
        for (case, expected) in cases.iter().zip(expected) {
            let wire: Value = serde_json::from_str(case.request.get()).unwrap();
            let params = &wire["params"];
            let request = EndSession {
                harness: params["harness"].as_str().unwrap().into(),
                session: params["session"].as_str().unwrap().into(),
                runner: params["runner"].as_str().map(Into::into),
            };
            assert_eq!(
                request_bytes(END, request.params()),
                case.request.get().as_bytes()
            );
            assert_eq!(
                end_session(&ServedService(case), &request).await.unwrap(),
                expected
            );
        }
        // Core's own constructor produces the first sample's bytes exactly.
        assert_eq!(
            request_bytes(END, EndSession::new("broca", "broca-ended").params()),
            cases[0].request.get().as_bytes()
        );
    }

    #[tokio::test]
    async fn end_session_retries_other_refusals_and_malformed_replies() {
        struct Reply(Result<Vec<u8>, ErrorBody>);
        #[async_trait::async_trait]
        impl SessionService for Reply {
            async fn call(&self, _: &str, _: Value) -> Result<Vec<u8>, ErrorBody> {
                self.0.clone()
            }
        }
        let request = EndSession::new("broca", "alfonso:bg_x");
        for reply in [
            Err(ErrorBody::new("caller_forbidden", "not the orchestrator")),
            Err(ErrorBody::new("timeout", "slow")),
            Ok(br#"{"result":{"found":true}}"#.to_vec()),
            Ok(br#"{"result":{"found":false,"ended_at_ms":5}}"#.to_vec()),
        ] {
            assert!(
                end_session(&Reply(reply.clone()), &request).await.is_err(),
                "{reply:?}"
            );
        }
    }

    #[test]
    fn lifecycle_is_advertised_only_by_entorhinal_serving_end_session() {
        let entorhinal = |operations: Value| {
            json!({"module_id":"entorhinal","roles":[{"role":"management_surface","operations":operations}],
                "capabilities":{"provides":["agent-identity/v1"]}})
        };
        let end = json!([{"name":"agent.register_session","kind":"mutate"},{"name":"agent.end_session","kind":"mutate"}]);
        assert!(catalog_advertises_session_lifecycle(&[entorhinal(
            end.clone()
        )]));
        // An Entorhinal from before the session-lifecycle release.
        assert!(!catalog_advertises_session_lifecycle(&[entorhinal(
            json!([{"name":"agent.register_session","kind":"mutate"}])
        )]));
        let mut other = entorhinal(end);
        other["module_id"] = json!("plexus");
        assert!(!catalog_advertises_session_lifecycle(&[other]));
        assert!(!catalog_advertises_session_lifecycle(&[]));
    }

    #[test]
    fn sha256sums_pin_every_copied_entorhinal_vector() {
        use sha2::{Digest, Sha256};
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../test-vectors/agent-sessions-v1");
        let sums = std::fs::read_to_string(root.join("SHA256SUMS")).unwrap();
        let mut listed = std::collections::BTreeSet::new();
        for line in sums.lines() {
            let (digest, name) = line.split_once("  ").unwrap();
            let bytes = std::fs::read(root.join(name)).unwrap();
            assert_eq!(format!("{:x}", Sha256::digest(&bytes)), digest, "{name}");
            assert!(
                listed.insert(name.to_owned()),
                "duplicate checksum for {name}"
            );
        }
        let fixtures: std::collections::BTreeSet<_> = std::fs::read_dir(root)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .filter(|name| name.ends_with(".json"))
            .collect();
        assert_eq!(fixtures, listed, "SHA256SUMS lists every JSON fixture");
    }

    /// A plan whose composition grants exactly `tags` on one tool.
    fn plan_granting(tags: &[&str]) -> Value {
        json!({"composition":{"providers":[
            {"provider":"aft","tools":[{"name":"read","capabilities":["code.read/v1"]}]},
            {"provider":"any-module","tools":[{"name":"tool","capabilities":tags}]}
        ],"step_transform_items":[]}})
    }

    #[test]
    fn network_is_derived_from_capability_tags_not_module_ids() {
        // Each network-reaching capability alone grants network, bare or
        // namespaced by whichever module serves it.
        for tag in NETWORK_CAPABILITIES {
            assert_eq!(
                network_for_plan(Some(&plan_granting(&[tag]))),
                Network::Yes,
                "{tag}"
            );
            let namespaced = format!("some-module:{tag}");
            assert_eq!(
                network_for_plan(Some(&plan_granting(&[&namespaced]))),
                Network::Yes,
                "{namespaced}"
            );
        }
        // None of them: no network, even when the tool is served by a module
        // that elsewhere serves network tools, or is named like one.
        for tags in [
            &[][..],
            &["code.read/v1", "code.edit/v1"][..],
            &["plexus:code.search/v1"][..],
            &[prefrontal_core::module_name!(":parent.ask/v1")][..],
        ] {
            assert_eq!(
                network_for_plan(Some(&plan_granting(tags))),
                Network::No,
                "{tags:?}"
            );
        }
        let named_like_network = json!({"composition":{"providers":[
            {"provider":"plexus","tools":[{"name":"web_search","capabilities":[]}]},
            {"provider":"cerebellum","tools":[{"name":"bash","capabilities":[]}]}
        ]}});
        assert_eq!(network_for_plan(Some(&named_like_network)), Network::No);
        // No plan, or one core cannot read: never `no`.
        assert_eq!(network_for_plan(None), Network::Unknown);
        for unreadable in [json!({}), json!({"composition":{}}), json!(null)] {
            assert_eq!(
                network_for_plan(Some(&unreadable)),
                Network::Unknown,
                "{unreadable}"
            );
        }
    }

    #[test]
    fn published_fetch_plans_derive_their_network_reach() {
        let plan = |name: &str| -> Value {
            let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../test-vectors/fetch-plan-v1/plans")
                .join(name);
            serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
        };
        // A worker and a head carry bash, browser and computer use.
        assert_eq!(
            network_for_plan(Some(&plan("broca-worker.json"))),
            Network::Yes
        );
        assert_eq!(
            network_for_plan(Some(&plan("broca-head.json"))),
            Network::Yes
        );
        // A reader that only reads files.
        assert_eq!(
            network_for_plan(Some(&plan("broca-reader.json"))),
            Network::No
        );
    }

    #[test]
    fn network_is_sent_only_when_entorhinal_advertises_it() {
        let request = Registration::head(
            AGENT,
            "pi",
            prefrontal_test_support::test_absolute_path!("/tmp/project/"),
            "pi-native",
        );
        let plain = request.with_network(Network::Yes, false);
        assert!(plain.params().get("network").is_none());
        for (network, wire) in [
            (Network::Yes, "yes"),
            (Network::No, "no"),
            (Network::Unknown, "unknown"),
        ] {
            let request = Registration::head(
                AGENT,
                "pi",
                prefrontal_test_support::test_absolute_path!("/tmp/project/"),
                "pi-native",
            )
            .with_network(network, true);
            assert_eq!(request.params()["network"], wire);
        }
        let entorhinal = |operations: Value| json!({"module_id":"entorhinal","roles":[{"role":"management_surface","operations":operations}]});
        // The 0.1.41 release serves session ends but not session network.
        let lifecycle_only = entorhinal(json!([{"name":END,"kind":"mutate"}]));
        assert!(!catalog_advertises(&[lifecycle_only], SET_NETWORK));
        assert!(catalog_advertises(
            &[entorhinal(
                json!([{"name":END,"kind":"mutate"},{"name":SET_NETWORK,"kind":"mutate"}])
            )],
            SET_NETWORK
        ));
        assert_eq!(LifecycleGate::network().operation, SET_NETWORK);
        assert_eq!(LifecycleGate::shared().operation, END);
    }

    #[tokio::test]
    async fn broca_registration_carries_the_sent_plans_network_reach() {
        use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};
        let scratch = ScratchDir::new("entorhinal-broca-network");
        let store = open_migrated_for_tests(&dev_descriptor(
            "entorhinal-broca-network",
            scratch.path().join("store.sqlite").to_string_lossy(),
        ))
        .unwrap();
        let both = Advertised { network: true };
        let registered = |session: &'static str,
                          declared: Option<Network>,
                          sends: Vec<(Advertised, Option<Network>)>| {
            let store = &store;
            async move {
                let sessions = BrocaRegistrations::default();
                sessions.set_initiator(session, "sidekick", Some(AGENT.into()));
                if let Some(network) = declared {
                    sessions.declare_network(session, network);
                }
                let identity = crate::llm_runner_consumer::bind_identity(
                    std::path::Path::new(prefrontal_test_support::test_absolute_path!(
                        "/tmp/project/"
                    )),
                    session,
                );
                let service = Service::new("held_here", 1, json!("local"));
                for (advertised, plan_network) in sends {
                    sessions
                        .before_send_using(
                            Some(store),
                            &identity,
                            std::path::Path::new(prefrontal_test_support::test_absolute_path!(
                                "/tmp/project/"
                            )),
                            &service,
                            advertised,
                            plan_network,
                        )
                        .await;
                }
                let calls = service.calls.lock().unwrap();
                calls
                    .iter()
                    .map(|(method, params)| {
                        assert_eq!(method, REGISTER);
                        params.get("network").cloned()
                    })
                    .collect::<Vec<_>>()
            }
        };
        // The first send's plan decides; later sends without a plan send nothing.
        assert_eq!(
            registered(
                "plan-yes",
                None,
                vec![(both, Some(Network::Yes)), (both, None)]
            )
            .await,
            [Some(json!("yes"))]
        );
        assert_eq!(
            registered("plan-no", None, vec![(both, Some(Network::No))]).await,
            [Some(json!("no"))]
        );
        // A session whose send carries no plan is unknown, never `no`.
        assert_eq!(
            registered("no-plan", None, vec![(both, None)]).await,
            [Some(json!("unknown"))]
        );
        // A session that declares its tools inline reports their reach; a
        // plan, when one rides on the send, is what the session runs with.
        assert_eq!(
            registered("declared-no", Some(Network::No), vec![(both, None)]).await,
            [Some(json!("no"))]
        );
        assert_eq!(
            registered(
                "declared-and-planned",
                Some(Network::No),
                vec![(both, Some(Network::Yes))]
            )
            .await,
            [Some(json!("yes"))]
        );
        // Before the advertisement nothing new goes out; the next send after
        // it registers once more with the plan's value.
        assert_eq!(
            registered(
                "upgrade",
                None,
                vec![
                    (NO_NETWORK, Some(Network::No)),
                    (NO_NETWORK, None),
                    (both, None),
                    (both, None),
                ]
            )
            .await,
            [None, Some(json!("no"))]
        );
    }
}
