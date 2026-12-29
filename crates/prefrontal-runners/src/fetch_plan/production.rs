//! The production side of preflight: the subc port, the shared manifest
//! cache and the spawn-stream follower that invalidates it, and the plan a
//! Broca worker is launched with.

use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use serde_json::{json, Map, Value};
use subc_client_rs::{CallError, CallOptions, ConsumerOptions, SubcConsumer};
use subc_protocol::{BindIdentity, RouteTarget};
use tokio::sync::Mutex as AsyncMutex;

use super::plan::{
    session_spec, worker_role_item, ComposedTool, ContextProviderManifest, Manifests, PlanSpec,
    RunnerCapabilities, SessionKind, AFT_PROVIDER, CORE_PROVIDER,
};
use super::preflight::{
    manifest_from_answer, Discovery, ManifestCache, PreflightError, PreflightPort, Preflighter,
    SpawnPosition, StepDeclaration, PREFLIGHT_DEADLINE,
};

// Leave time for authentication and route admission before the wire request.
// Once a request may have been sent, only plan composition can retry the read,
// under the whole-launch deadline.
const PREFLIGHT_SETUP_ALLOWANCE: Duration = Duration::from_secs(4);
const PREFLIGHT_CALL_BUDGET: Duration =
    PREFLIGHT_DEADLINE.saturating_add(PREFLIGHT_SETUP_ALLOWANCE);
// Let the port report its own failure (including whether the request was sent)
// before the preflighter's watchdog can replace it with a generic timeout.
const PREFLIGHT_WATCHDOG_MARGIN: Duration = Duration::from_secs(1);
const PREFLIGHT_WATCHDOG: Duration =
    PREFLIGHT_CALL_BUDGET.saturating_add(PREFLIGHT_WATCHDOG_MARGIN);
const PREFLIGHT_ADMISSION_MAX_ATTEMPTS: usize = 3;
const PREFLIGHT_ADMISSION_BACKOFF: Duration = Duration::from_millis(100);
const PROVIDER_BUSY_BACKOFF: [Duration; 2] =
    [Duration::from_millis(500), Duration::from_millis(1_500)];

const LAUNCH_PREFLIGHT_BUDGET: Duration = Duration::from_secs(75);
const LAUNCH_PREFLIGHT_BACKOFF: [Duration; 3] = [
    Duration::from_secs(1),
    Duration::from_secs(3),
    Duration::from_secs(9),
];

pub fn launch_preflight_deadline() -> tokio::time::Instant {
    tokio::time::Instant::now() + LAUNCH_PREFLIGHT_BUDGET
}

/// The manifest cache every launch in this process shares.
pub fn shared_cache() -> Arc<ManifestCache> {
    static CACHE: OnceLock<Arc<ManifestCache>> = OnceLock::new();
    Arc::clone(CACHE.get_or_init(|| {
        let cache = Arc::new(ManifestCache::new());
        prefrontal_core::held_memory::track(&cache);
        cache
    }))
}

/// Preflights over subc: `tool.catalog` and `role.describe` on the
/// provider's tool route. Scoped preflights use the admitted session's folder
/// and project; discovery without a session reads the provider's defaults.
pub struct SubcPreflightPort {
    connection_file: PathBuf,
    consumer: AsyncMutex<Option<Arc<SubcConsumer>>>,
    head_scope: Option<crate::flow_relay::HeadScope>,
    startup_deadline: Option<tokio::time::Instant>,
    /// Preflights still using each open route. The subc client hands every
    /// open with the same target, identity and scope the same cached route, so
    /// two preflights to one provider for the same project folder (and the
    /// same scope, if any) share it. Closing it after one request ended the
    /// other's request with "route closed by close_handle"; the last user
    /// closes it instead.
    route_users: RouteUsers,
    #[cfg(any(test, feature = "test-support"))]
    pub test_scoped_call: Option<
        Box<
            dyn Fn(&BindIdentity, Option<&subc_client_rs::ScopeSelector>, &str, &Value) -> Value
                + Send
                + Sync,
        >,
    >,
    #[cfg(any(test, feature = "test-support"))]
    pub test_call: Option<
        Box<
            dyn Fn(&BindIdentity, &str, &Value) -> Result<Value, subc_protocol::ErrorBody>
                + Send
                + Sync,
        >,
    >,
}

impl SubcPreflightPort {
    pub fn new(connection_file: impl Into<PathBuf>) -> Self {
        Self {
            connection_file: connection_file.into(),
            consumer: AsyncMutex::new(None),
            head_scope: None,
            startup_deadline: None,
            route_users: RouteUsers::default(),
            #[cfg(any(test, feature = "test-support"))]
            test_scoped_call: None,
            #[cfg(any(test, feature = "test-support"))]
            test_call: None,
        }
    }

    pub fn with_head_scope(mut self, scope: crate::flow_relay::HeadScope) -> Self {
        self.head_scope = Some(scope);
        self
    }

    /// Retry the connection step during detached-reader recovery. The caller
    /// holds the original scope and bounds the whole setup, including each dial.
    pub fn with_startup_deadline(mut self, deadline: Option<tokio::time::Instant>) -> Self {
        self.startup_deadline = deadline;
        self
    }

    async fn consumer(&self) -> Result<Arc<SubcConsumer>, String> {
        let mut consumer = self.consumer.lock().await;
        if let Some(consumer) = consumer.as_ref() {
            return Ok(Arc::clone(consumer));
        }
        let connected = connect_preflight(self.startup_deadline, || {
            SubcConsumer::connect(&self.connection_file, ConsumerOptions::default())
        })
        .await
        .map_err(|error| format!("could not connect to the subc daemon: {error}"))?;
        let connected = Arc::new(connected);
        *consumer = Some(Arc::clone(&connected));
        Ok(connected)
    }

    async fn call(
        &self,
        module: &str,
        cwd: &Path,
        name: &str,
        arguments: Value,
    ) -> Result<Value, PreflightError> {
        self.call_in(
            PreflightRoute::Tool(self.head_scope.as_ref()),
            module,
            cwd,
            name,
            arguments,
        )
        .await
    }

    /// One `{method, params}` op on the module's own route, as
    /// step-transform-provider/v2 permits preflight before a session exists. Like the tool
    /// calls, it retries route admission and closes a shared route only when
    /// no other preflight still uses it (see `RouteUsers`).
    async fn module_call(
        &self,
        module: &str,
        cwd: &Path,
        method: &str,
        params: Value,
    ) -> Result<Value, PreflightError> {
        let deadline = tokio::time::Instant::now() + PREFLIGHT_CALL_BUDGET;
        retry_provider_busy(deadline, || {
            self.module_call_once(module, cwd, method, &params, deadline)
        })
        .await
    }

    async fn module_call_once(
        &self,
        module: &str,
        cwd: &Path,
        method: &str,
        params: &Value,
        deadline: tokio::time::Instant,
    ) -> Result<Value, PreflightError> {
        crate::project_root_guard::check_project_root(cwd, "fetch_plan::preflight").map_err(
            |error| PreflightError::Transport {
                module: module.into(),
                stage: "project root admission",
                code: error.code.into(),
                message: error.message,
            },
        )?;
        let scope = self.head_scope.as_ref();
        let identity = identity_in(scope, cwd);
        let selector = scope
            .map(|scope| {
                crate::outbound_scope::core_scope_selector(
                    &scope.scope_ref,
                    scope.scope_epoch,
                    &scope.attributes,
                    module,
                )
                .map_err(|error| PreflightError::Transport {
                    module: module.into(),
                    stage: "scope admission",
                    code: "preflight_scope_refused".into(),
                    message: error.message(),
                })
            })
            .transpose()?;
        #[cfg(any(test, feature = "test-support"))]
        if let Some(call) = self.test_scoped_call.as_ref() {
            return Ok(call(&identity, selector.as_ref(), method, params));
        }
        let consumer = self
            .consumer()
            .await
            .map_err(|message| PreflightError::Transport {
                module: module.to_owned(),
                stage: "subc connect/authentication",
                code: "preflight_unreachable".into(),
                message: format!("request not sent: {message}"),
            })?;
        let body =
            serde_json::to_vec(&json!({"method": method, "params": params})).map_err(|error| {
                PreflightError::Transport {
                    module: module.to_owned(),
                    stage: "request encoding",
                    code: "preflight_encode".into(),
                    message: format!("request not sent: {error}"),
                }
            })?;
        let options = transform_preflight_options();
        let mut attempt = 0;
        let reply = loop {
            attempt += 1;
            let handle = retry_preflight_admission(module, deadline, false, |timeout| {
                let mut options = options.clone();
                options.timeout = timeout;
                let identity = identity.clone();
                let selector = selector.clone();
                let consumer = &consumer;
                async move {
                    let target = RouteTarget::ManagementSurface {
                        module_id: module.into(),
                    };
                    match selector {
                        Some(selector) => {
                            crate::outbound_scope::open_core_route_scoped_raw(
                                consumer,
                                target,
                                module,
                                identity,
                                selector,
                                &scope.expect("selector has a scope").attributes,
                                options,
                            )
                            .await
                        }
                        None => {
                            crate::route_open::open_route(consumer, target, identity, options).await
                        }
                    }
                }
            })
            .await?;
            let route_user = self.route_users.acquire(
                route_key(&handle),
                close_preflight_route(&consumer, &handle, None),
            );
            let mut call = options.clone();
            call.timeout = PREFLIGHT_DEADLINE
                .min(deadline.saturating_duration_since(tokio::time::Instant::now()));
            let result = call_once(module, consumer.request(&handle, body.clone(), call)).await;
            if let Some(close) = route_user.finish(false) {
                let _ = close.await;
            }
            match result {
                Err(PreflightError::Transport { ref code, .. })
                    if code == "preflight_not_sent" && attempt == 1 => {}
                result => break result?,
            }
        };
        serde_json::from_slice(&reply).map_err(|error| PreflightError::Malformed {
            module: module.to_owned(),
            message: error.to_string(),
        })
    }

    /// One provider call, on a route bound to `scope` when there is one and
    /// on core's anonymous preflight identity otherwise.
    async fn call_in(
        &self,
        route: PreflightRoute<'_>,
        module: &str,
        cwd: &Path,
        name: &str,
        arguments: Value,
    ) -> Result<Value, PreflightError> {
        // A dial that recovered inside the reader's setup window must still
        // have time to open its scoped route using that same deadline.
        let deadline = self
            .startup_deadline
            .unwrap_or_else(|| tokio::time::Instant::now() + PREFLIGHT_CALL_BUDGET);
        retry_provider_busy(deadline, || {
            self.call_in_once(route, module, cwd, name, &arguments, deadline)
        })
        .await
    }

    pub async fn scoped_run_catalog(
        &self,
        module: &str,
        cwd: &Path,
        request: Value,
        scope: &crate::flow_relay::HeadScope,
    ) -> Result<Value, PreflightError> {
        self.call_in(
            PreflightRoute::RunCatalog(scope),
            module,
            cwd,
            cortexkit_role_tool_provider::ops::TOOL_CATALOG,
            request,
        )
        .await
    }

    async fn call_in_once(
        &self,
        route: PreflightRoute<'_>,
        module: &str,
        cwd: &Path,
        name: &str,
        arguments: &Value,
        deadline: tokio::time::Instant,
    ) -> Result<Value, PreflightError> {
        let scope = match route {
            PreflightRoute::Tool(scope) => scope,
            PreflightRoute::RunCatalog(scope) => Some(scope),
        };
        // AFT admits `confine` only on a route bound with a daemon-stamped
        // scope, and freezes the confinement on that route's scope. A
        // confined catalog request from a port with no scope can only be
        // refused, and sending it would ask AFT to confine core's anonymous
        // preflight identity rather than the session that will use the tools.
        // Refuse it here, before any route opens, with AFT's own code and
        // message. Unconfined preflights are unaffected.
        if name == cortexkit_role_tool_provider::ops::TOOL_CATALOG
            && scope.is_none()
            && arguments
                .get("params")
                .and_then(|params| params.get(crate::fetch_plan::preflight::CONFINE_PARAM))
                .is_some()
        {
            return Err(PreflightError::Transport {
                module: module.into(),
                stage: "scope admission",
                code: crate::fetch_plan::preflight::CONFINE_REQUIRES_SCOPED_WORKER.into(),
                message: crate::fetch_plan::preflight::CONFINE_REQUIRES_SCOPED_WORKER_MESSAGE
                    .into(),
            });
        }
        crate::project_root_guard::check_project_root(cwd, "fetch_plan::preflight").map_err(
            |error| PreflightError::Transport {
                module: module.into(),
                stage: "project root admission",
                code: error.code.into(),
                message: error.message,
            },
        )?;
        let identity = identity_in(scope, cwd);
        let selector = scope
            .map(|scope| {
                crate::outbound_scope::core_scope_selector(
                    &scope.scope_ref,
                    scope.scope_epoch,
                    &scope.attributes,
                    module,
                )
                .map_err(|error| PreflightError::Transport {
                    module: module.into(),
                    stage: "scope admission",
                    code: "preflight_scope_refused".into(),
                    message: error.message(),
                })
            })
            .transpose()?;
        #[cfg(any(test, feature = "test-support"))]
        if let Some(call) = self.test_scoped_call.as_ref() {
            return Ok(call(&identity, selector.as_ref(), name, arguments));
        }
        #[cfg(any(test, feature = "test-support"))]
        if let Some(call) = self.test_call.as_ref() {
            return call(&identity, name, arguments)
                .map_err(|body| preflight_call_error(module, CallError::Module(body)));
        }
        let pass = refresh_routes::current(&self.connection_file, scope);
        let transport_port = pass.as_ref().map_or(self, |pass| &pass.port);
        let transport = |stage, code: &str, message: String| PreflightError::Transport {
            module: module.to_owned(),
            stage,
            code: code.to_owned(),
            message,
        };
        let consumer = transport_port.consumer().await.map_err(|message| {
            transport(
                "subc connect/authentication",
                "preflight_unreachable",
                format!("request not sent: {message}"),
            )
        })?;
        let body = serde_json::to_vec(&json!({"name": name, "arguments": arguments})).map_err(
            |error| {
                transport(
                    "request encoding",
                    "preflight_encode",
                    format!("request not sent: {error}"),
                )
            },
        )?;
        let options = CallOptions {
            timeout: PREFLIGHT_DEADLINE,
            role_versions: Some(
                [(
                    cortexkit_role_tool_provider::ROLE.to_owned(),
                    cortexkit_role_tool_provider::VERSION.to_owned(),
                )]
                .into(),
            ),
            ..CallOptions::default()
        };
        let options = match route {
            PreflightRoute::Tool(_) => options,
            PreflightRoute::RunCatalog(_) => run_catalog_options(options).map_err(|error| {
                transport(
                    "request encoding",
                    "preflight_encode",
                    format!("request not sent: {error}"),
                )
            })?,
        };

        // A second attempt covers the one race the user count leaves open: a
        // preflight that received the shared route just before its last user
        // closed it. Its request was never sent, so sending it again on a
        // fresh route is safe.
        let mut attempt = 0;
        let reply = loop {
            attempt += 1;
            let keep_refusal = matches!(route, PreflightRoute::RunCatalog(_));
            let handle = retry_preflight_admission(module, deadline, keep_refusal, |timeout| {
                let mut options = options.clone();
                options.timeout = timeout;
                let identity = identity.clone();
                let selector = selector.clone();
                let consumer = &consumer;
                async move {
                    let target = RouteTarget::ToolProvider {
                        module_id: module.into(),
                    };
                    match selector {
                        Some(selector) => {
                            crate::outbound_scope::open_core_route_scoped_raw(
                                consumer,
                                target,
                                module,
                                identity,
                                selector,
                                &scope.expect("selector has a scope").attributes,
                                options,
                            )
                            .await
                        }
                        None => {
                            crate::route_open::open_route(consumer, target, identity, options).await
                        }
                    }
                }
            })
            .await?;
            let key = route_key(&handle);
            let route_user = transport_port.route_users.acquire(
                key,
                close_preflight_route(&consumer, &handle, pass.as_deref()),
            );
            if let Some(pass) = &pass {
                pass.remember(handle.clone());
            }
            let mut call = options.clone();
            call.timeout = PREFLIGHT_DEADLINE
                .min(deadline.saturating_duration_since(tokio::time::Instant::now()));
            let result = call_once(module, consumer.request(&handle, body.clone(), call)).await;
            if let Ok(reply) = &result {
                if let Some(prefix) = malformed_describe_reply_prefix(name, reply) {
                    tracing::warn!(
                        provider = module,
                        scope_kind = if scope.is_some() { "scoped" } else { "unscoped" },
                        op = name,
                        route_channel = handle.channel,
                        route_epoch = handle.epoch,
                        reply_byte_length = reply.len(),
                        reply_prefix_bytes = ?prefix,
                        "provider role.describe reply failed to decode"
                    );
                }
            }
            let not_sent = matches!(
                &result,
                Err(PreflightError::Transport { code, .. }) if code == "preflight_not_sent"
            );
            if let Some(close) = route_user.finish(not_sent) {
                let _ = close.await;
            }
            match result {
                Err(PreflightError::Transport { ref code, .. })
                    if code == "preflight_not_sent" && attempt == 1 => {}
                result => break result?,
            }
        };
        serde_json::from_slice(&reply).map_err(|error| PreflightError::Malformed {
            module: module.to_owned(),
            message: error.to_string(),
        })
    }

    /// Follow the daemon's spawn stream for the life of the process, marking
    /// a module's manifests stale on each new spawn and every manifest stale
    /// on a gap or a lost stream.
    async fn follow_spawns(&self, cache: Arc<ManifestCache>) {
        loop {
            match self.consumer().await {
                Ok(consumer) => {
                    let since =
                        cache
                            .cursor()
                            .map(|position| subc_client_rs::consumer::SpawnCursor {
                                daemon_incarnation: position.daemon_incarnation,
                                seq: position.seq,
                            });
                    match consumer.spawn_subscribe(since.clone()).await {
                        Ok(mut stream) => {
                            if since.is_none() {
                                // Nothing before now is known.
                                cache.resume_from(None);
                            }
                            loop {
                                match stream.next().await {
                                    Ok(Some(event)) => cache.observe_spawn_event(
                                        SpawnPosition {
                                            daemon_incarnation: event.cursor.daemon_incarnation,
                                            seq: event.cursor.seq,
                                        },
                                        &event.module_id,
                                        event.kind
                                            == subc_client_rs::consumer::SpawnEventKind::Spawned,
                                    ),
                                    Ok(None) | Err(_) => break,
                                }
                            }
                        }
                        Err(error) => {
                            eprintln!("[preflight] spawn_subscribe failed: {error}");
                        }
                    }
                }
                Err(error) => eprintln!("[preflight] {error}"),
            }
            cache.stream_lost();
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    }
}

mod refresh_routes;
pub(super) use refresh_routes::head_refresh_routes_active;
pub use refresh_routes::with_head_refresh_routes;

fn transform_preflight_options() -> CallOptions {
    CallOptions {
        timeout: PREFLIGHT_DEADLINE,
        role_versions: Some(
            [(
                cortexkit_role_step_transform_provider::ROLE.to_owned(),
                cortexkit_role_step_transform_provider::VERSION.to_owned(),
            )]
            .into(),
        ),
        ..Default::default()
    }
}

/// The route identity a preflight binds with: the scope's tool-route harness
/// and session when it runs under a scope, else core's anonymous preflight.
fn identity_in(scope: Option<&crate::flow_relay::HeadScope>, _cwd: &Path) -> BindIdentity {
    // AFT's harness selects its storage namespace and must be a known harness.
    // Folder and project travel on the scope, not these route labels.
    if let Some(scope) = scope {
        return BindIdentity::new(
            crate::llm_runner_consumer::tool_route_harness(&scope.harness),
            &scope.session_id,
        );
    }
    BindIdentity::new("runner", "preflight")
}

/// AFT's route-bind rule for the harness field: a closed vocabulary, with
/// every other value refused as `config_divergence`.
#[cfg(any(test, feature = "test-support"))]
pub fn aft_admits_harness(harness: &str) -> bool {
    matches!(harness, "opencode" | "pi" | "runner")
        || harness.starts_with("mcp:")
        || harness.starts_with("fed:")
}

/// The refusal code a provider answers a route bind with when it rejects the
/// bind's configure payload, for example a harness outside AFT's closed
/// vocabulary. The payload is built by core and does not change between
/// attempts, so a repeat gets the same answer.
pub const CONFIG_DIVERGENCE: &str = "config_divergence";

#[derive(Clone, Copy)]
enum PreflightRoute<'a> {
    Tool(Option<&'a crate::flow_relay::HeadScope>),
    RunCatalog(&'a crate::flow_relay::HeadScope),
}

/// A provider names the reply format in its catalog by what the asking
/// connection declared. The program's executor gets these answers in place of
/// its own read, so they have to name the format its calls will come back in:
/// this declares what the executor declares on its own routes.
fn run_catalog_options(
    options: CallOptions,
) -> Result<CallOptions, subc_client_rs::ConsumerCapabilityError> {
    [
        cortexkit_role_tool_provider::HELD_REPLY_V1,
        cortexkit_role_tool_provider::HELD_UPDATE_CAPABILITY,
        cortexkit_role_tool_provider::TOOL_RESULT_V1_CAPABILITY,
    ]
    .into_iter()
    .try_fold(options, CallOptions::with_consumer_capability)
}

/// The preflight error for a route.open refusal that repeating the same open
/// cannot change, or `None` when the refusal is worth another attempt.
fn final_route_open_refusal(
    module: &str,
    refusal: &subc_protocol::ErrorBody,
    keep_refusal: bool,
) -> Option<PreflightError> {
    // A program catalog may omit unavailable providers. Preserve typed
    // refusals so that a scope or authority denial cannot look like an outage.
    (keep_refusal || refusal.code == CONFIG_DIVERGENCE).then(|| PreflightError::Refused {
        module: module.into(),
        code: refusal.code.clone(),
        message: refusal.message.clone(),
        temporary: super::preflight::refusal_retry_class(refusal.detail.as_ref()),
    })
}

/// A failed route.open, as [`retry_preflight_admission`] judges it.
trait AdmissionFailure: std::fmt::Display {
    /// The error to return at once, or `None` to try the open again.
    fn final_error(&self, module: &str, keep_refusal: bool) -> Option<PreflightError>;
}

impl AdmissionFailure for CallError {
    fn final_error(&self, module: &str, keep_refusal: bool) -> Option<PreflightError> {
        match self {
            CallError::Module(body) => Some(preflight_call_error(
                module,
                CallError::Module(body.clone()),
            )),
            _ => crate::route_open::refusal_body(self)
                .and_then(|refusal| final_route_open_refusal(module, refusal, keep_refusal)),
        }
    }
}

/// How many preflights are using each open route, keyed by the handle's
/// channel and connection epoch (a handle has no other identity it exposes).
#[derive(Default)]
struct RouteUsers(std::sync::Mutex<std::collections::HashMap<(u16, u32), usize>>);

fn route_key(handle: &subc_client_rs::RouteHandle) -> (u16, u32) {
    (handle.channel, handle.epoch)
}

// Capture bytes rather than a parsed Value: decoding otherwise discards the
// body needed to distinguish a provider reply from a transport mix-up.
fn malformed_describe_reply_prefix<'a>(op: &str, reply: &'a [u8]) -> Option<&'a [u8]> {
    (op == cortexkit_role_tool_provider::ops::ROLE_DESCRIBE
        && serde_json::from_slice::<cortexkit_role_tool_provider::describe::RoleDescribe>(reply)
            .is_err())
    .then(|| &reply[..reply.len().min(512)])
}

type RouteClose = Option<tokio::task::JoinHandle<()>>;

fn close_preflight_route<'a>(
    consumer: &'a Arc<SubcConsumer>,
    handle: &'a subc_client_rs::RouteHandle,
    pass: Option<&'a refresh_routes::Pass>,
) -> impl FnOnce(bool) -> RouteClose + 'a {
    move |not_sent| {
        if let Some(pass) = pass {
            if !not_sent {
                return None;
            }
            pass.forget(route_key(handle));
        }
        let consumer = Arc::clone(consumer);
        let handle = handle.clone();
        // A dropped request may be the last user. Detach the close so dropping
        // either the request or the join handle cannot cancel it. A request that is
        // dropped after its runtime ended leaves nothing to close.
        let runtime = tokio::runtime::Handle::try_current().ok()?;
        Some(runtime.spawn(async move {
            let _ = consumer
                .close_handle(&handle, subc_client_rs::CloseRouteOptions::default())
                .await;
        }))
    }
}

struct RouteUser<'a, Close: FnOnce(bool) -> RouteClose> {
    users: &'a RouteUsers,
    key: (u16, u32),
    close: Option<Close>,
}

impl<Close: FnOnce(bool) -> RouteClose> RouteUser<'_, Close> {
    fn finish(mut self, not_sent: bool) -> RouteClose {
        self.release(not_sent)
    }

    fn release(&mut self, not_sent: bool) -> RouteClose {
        let close = self.close.take()?;
        if self.users.release(self.key) {
            return close(not_sent);
        }
        None
    }
}

impl<Close: FnOnce(bool) -> RouteClose> Drop for RouteUser<'_, Close> {
    fn drop(&mut self) {
        drop(self.release(false));
    }
}

impl RouteUsers {
    fn acquire<Close: FnOnce(bool) -> RouteClose>(
        &self,
        key: (u16, u32),
        close: Close,
    ) -> RouteUser<'_, Close> {
        *self
            .0
            .lock()
            .expect("route users poisoned")
            .entry(key)
            .or_default() += 1;
        RouteUser {
            users: self,
            key,
            close: Some(close),
        }
    }

    /// Whether the caller was the route's last user, and so should close it.
    fn release(&self, key: (u16, u32)) -> bool {
        let mut users = self.0.lock().expect("route users poisoned");
        match users.get_mut(&key) {
            Some(count) if *count > 1 => {
                *count -= 1;
                false
            }
            _ => {
                users.remove(&key);
                true
            }
        }
    }
}

async fn retry_preflight_admission<T, E, F, Fut>(
    module: &str,
    deadline: tokio::time::Instant,
    keep_refusal: bool,
    mut open: F,
) -> Result<T, PreflightError>
where
    E: AdmissionFailure,
    F: FnMut(Duration) -> Fut,
    Fut: std::future::Future<Output = Result<T, E>>,
{
    let started = tokio::time::Instant::now();
    let mut detail = String::new();
    let mut attempts = 0;
    for attempt in 1..=PREFLIGHT_ADMISSION_MAX_ATTEMPTS {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            break;
        }
        attempts = attempt;
        match open(PREFLIGHT_DEADLINE.min(remaining)).await {
            Ok(handle) => return Ok(handle),
            // A provider error body, or a refusal the same open would get
            // again (a rejected bind payload), is the answer: return it.
            Err(error) => match error.final_error(module, keep_refusal) {
                Some(error) => return Err(error),
                // Anything else describes the control request, not a
                // provider request. Even a lost route.open reply is safe to
                // retry before request().
                None => detail = error.to_string(),
            },
        }
        if attempt < PREFLIGHT_ADMISSION_MAX_ATTEMPTS {
            tokio::time::sleep(
                PREFLIGHT_ADMISSION_BACKOFF
                    .min(deadline.saturating_duration_since(tokio::time::Instant::now())),
            )
            .await;
        }
    }
    Err(PreflightError::Transport {
        module: module.into(),
        stage: "core call admission",
        code: "preflight_admission_retry_exhausted".into(),
        message: format!("request not sent: route.open admission retry budget exhausted after {attempts} attempts ({} ms); retrying the work item is safe: {detail}", started.elapsed().as_millis()),
    })
}

async fn retry_provider_busy<T, F, Fut>(
    deadline: tokio::time::Instant,
    mut request: F,
) -> Result<T, PreflightError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, PreflightError>>,
{
    let mut backoff = PROVIDER_BUSY_BACKOFF.into_iter();
    loop {
        let mut result = request().await;
        if let Err(PreflightError::Refused { code, message, .. }) = &mut result {
            // Only replay a provider refusal that confirms the operation did not start.
            if code == "provider_busy" && message.contains("no operation ran") {
                let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                if let Some(delay) = backoff.next().filter(|delay| *delay < remaining) {
                    tokio::time::sleep(delay).await;
                    continue;
                }
                message.push_str("\nThe provider was too busy to answer, three times; nothing ran. Send the same request again in a minute.");
            }
        }
        return result;
    }
}

async fn call_once(
    module: &str,
    call: impl std::future::Future<Output = Result<Vec<u8>, CallError>>,
) -> Result<Vec<u8>, PreflightError> {
    let started = tokio::time::Instant::now();
    // Admission may be retried before this point. Once request() starts, even a
    // socket EOF can follow a sent request; return its outcome without replaying.
    call.await.map_err(|error| match error {
        CallError::Module(body) => preflight_call_error(module, CallError::Module(body)),
        CallError::NotSent(source) => {
            let detail = source.to_string();
            let message = if detail.contains("call deadline elapsed") {
                format!("request not sent: core's call deadline elapsed before sending (queued {} ms): {detail}", started.elapsed().as_millis())
            } else {
                format!("request not sent: core's call admission failed after {} ms: {detail}", started.elapsed().as_millis())
            };
            PreflightError::Transport { module: module.to_owned(), stage: "core call admission", code: "preflight_not_sent".into(), message }
        }
        other => PreflightError::Transport {
            module: module.to_owned(), stage: "subc call (send status unknown)", code: "preflight_unavailable".into(), message: format!("core's subc call failed after {} ms: {other}", started.elapsed().as_millis()),
        },
    })
}

fn preflight_call_error(module: &str, error: CallError) -> PreflightError {
    match error {
        CallError::Module(body) if body.code == "plan_param_refused" => {
            PreflightError::PlanParamRefused {
                module: module.into(),
                message: body.message,
                detail: body.detail.unwrap_or(Value::Null),
            }
        }
        CallError::Module(body) => PreflightError::Refused {
            module: module.into(),
            temporary: super::preflight::refusal_retry_class(body.detail.as_ref()),
            code: body.code,
            message: body.message,
        },
        other => PreflightError::Transport {
            module: module.into(),
            stage: "scoped route open",
            code: "preflight_scope_unavailable".into(),
            message: other.to_string(),
        },
    }
}

impl PreflightPort for SubcPreflightPort {
    fn catalog<'a>(
        &'a self,
        module: &'a str,
        cwd: &'a Path,
        request: Value,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Value, PreflightError>> + Send + 'a>,
    > {
        Box::pin(self.call(
            module,
            cwd,
            cortexkit_role_tool_provider::ops::TOOL_CATALOG,
            request,
        ))
    }

    fn describe<'a>(
        &'a self,
        module: &'a str,
        cwd: &'a Path,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Value, PreflightError>> + Send + 'a>,
    > {
        Box::pin(self.call(
            module,
            cwd,
            cortexkit_role_tool_provider::ops::ROLE_DESCRIBE,
            json!({}),
        ))
    }

    fn scoped_describe<'a>(
        &'a self,
        module: &'a str,
        cwd: &'a Path,
        scope: &'a crate::flow_relay::HeadScope,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Value, PreflightError>> + Send + 'a>,
    > {
        Box::pin(self.call_in(
            PreflightRoute::Tool(Some(scope)),
            module,
            cwd,
            cortexkit_role_tool_provider::ops::ROLE_DESCRIBE,
            json!({}),
        ))
    }

    fn step_declaration<'a>(
        &'a self,
        module: &'a str,
        cwd: &'a Path,
        preset: &'a str,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<StepDeclaration, PreflightError>> + Send + 'a>,
    > {
        Box::pin(super::step_transform::ask(
            module,
            preset,
            move |method, params| self.module_call(module, cwd, method, params),
        ))
    }

    /// The same call a port built `with_head_scope(scope)` makes: bound to
    /// the scope's harness and session, under its selector.
    fn scoped_catalog<'a>(
        &'a self,
        module: &'a str,
        cwd: &'a Path,
        request: Value,
        scope: &'a crate::flow_relay::HeadScope,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Value, PreflightError>> + Send + 'a>,
    > {
        Box::pin(self.call_in(
            PreflightRoute::Tool(Some(scope)),
            module,
            cwd,
            cortexkit_role_tool_provider::ops::TOOL_CATALOG,
            request,
        ))
    }
}

/// Ordinary workers keep the legacy preflight identity and params. Only explicit
/// path approvals need the launching head's authority, including on retries.
pub fn worker_preflight_context(
    allow_paths: &Value,
    mut worker_params: Value,
    resolve_head_scope: impl FnOnce() -> Result<
        crate::flow_relay::HeadScope,
        crate::flow_relay::FlowCallerRefusal,
    >,
) -> Result<(Option<crate::flow_relay::HeadScope>, Value), crate::flow_relay::FlowCallerRefusal> {
    if allow_paths
        .as_array()
        .is_some_and(|paths| !paths.is_empty())
    {
        let scope = resolve_head_scope()?;
        worker_params["allow_paths"] = crate::work_allow_paths::grant_list(allow_paths);
        Ok((Some(scope), worker_params))
    } else {
        Ok((None, worker_params))
    }
}

/// Launch approvals are authorization checks, so never reuse another head's
/// cached catalog or a timed-out check's earlier answer.
pub fn head_preflighter(
    connection_file: &Path,
    machine_id: &str,
    scope: crate::flow_relay::HeadScope,
) -> Preflighter<SubcPreflightPort> {
    head_preflighter_with_port(SubcPreflightPort::new(connection_file), machine_id, scope)
}

pub fn head_preflighter_with_port(
    port: SubcPreflightPort,
    machine_id: &str,
    scope: crate::flow_relay::HeadScope,
) -> Preflighter<SubcPreflightPort> {
    let session = scope.session_id.clone();
    let mut preflighter = Preflighter::new(
        Arc::new(ManifestCache::new()),
        port.with_head_scope(scope),
        machine_id,
    )
    .with_diagnostics(shared_cache())
    .with_deadline(PREFLIGHT_WATCHDOG);
    preflighter.app_server_session = session;
    preflighter
}

/// This process's preflighter: one port and one spawn follower per process.
pub fn shared_preflighter(
    connection_file: &Path,
    machine_id: &str,
) -> Arc<Preflighter<Arc<SubcPreflightPort>>> {
    static PREFLIGHTER: OnceLock<Arc<Preflighter<Arc<SubcPreflightPort>>>> = OnceLock::new();
    Arc::clone(PREFLIGHTER.get_or_init(|| {
        let port = Arc::new(SubcPreflightPort::new(connection_file));
        let follower = Arc::clone(&port);
        let cache = shared_cache();
        let followed = Arc::clone(&cache);
        tokio::spawn(async move { follower.follow_spawns(followed).await });
        Arc::new(Preflighter::new(cache, port, machine_id).with_deadline(PREFLIGHT_WATCHDOG))
    }))
}

/// Read the planned shell schemas under the admitted worker's scope. Launch
/// approval preflights can run before that scope exists, or under the head's
/// authority; neither catalog determines what Broca will serve the worker.
/// Use the frozen item params without caching another session's answer.
#[cfg(test)]
pub async fn worker_shell_takes_runon<P: PreflightPort>(
    port: &P,
    cwd: &Path,
    spec: &PlanSpec,
    scope: &crate::flow_relay::HeadScope,
) -> Result<bool, PreflightError> {
    worker_shell_takes_runon_until(port, cwd, spec, scope, launch_preflight_deadline()).await
}

pub async fn worker_shell_takes_runon_until<P: PreflightPort>(
    port: &P,
    cwd: &Path,
    spec: &PlanSpec,
    scope: &crate::flow_relay::HeadScope,
    deadline: tokio::time::Instant,
) -> Result<bool, PreflightError> {
    retry_preflight_until(deadline, || async {
        worker_shell_takes_runon_once(port, cwd, spec, scope)
            .await
            .map_err(ComposeError::Preflight)
    })
    .await
    .map_err(|error| match error {
        ComposeError::Preflight(error) => error,
        ComposeError::NoRepositoryProvider => {
            unreachable!("shell catalog does not discover providers")
        }
        ComposeError::PersonaCapabilityUnserved { .. }
        | ComposeError::RequiredCapabilityUnserved(_) => {
            unreachable!("worker shell catalog does not resolve persona capabilities")
        }
    })
}

async fn worker_shell_takes_runon_once<P: PreflightPort>(
    port: &P,
    cwd: &Path,
    spec: &PlanSpec,
    scope: &crate::flow_relay::HeadScope,
) -> Result<bool, PreflightError> {
    let mut takes_runon = false;
    for item in &spec.tool_items {
        if !item.tools.iter().any(|tool| {
            tool.capabilities
                .iter()
                .any(|tag| tag == super::preflight::SHELL_EXEC_CAPABILITY)
        }) {
            continue;
        }
        let mut request = json!({"params": item.item.params});
        if let Some(preset) = &item.item.preset {
            request["preset"] = json!(preset);
        }
        let answer = port
            .scoped_catalog(&item.item.provider, cwd, request, scope)
            .await?;
        let mut manifest = manifest_from_answer(&item.item.provider, &answer)?;
        manifest.tools = item.tools.clone();
        takes_runon |= manifest.shell_takes_runon();
    }
    Ok(takes_runon)
}

#[cfg(not(any(test, feature = "test-support")))]
impl PreflightPort for Arc<SubcPreflightPort> {
    fn catalog<'a>(
        &'a self,
        module: &'a str,
        cwd: &'a Path,
        request: Value,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Value, PreflightError>> + Send + 'a>,
    > {
        self.as_ref().catalog(module, cwd, request)
    }

    fn describe<'a>(
        &'a self,
        module: &'a str,
        cwd: &'a Path,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Value, PreflightError>> + Send + 'a>,
    > {
        self.as_ref().describe(module, cwd)
    }

    fn scoped_describe<'a>(
        &'a self,
        module: &'a str,
        cwd: &'a Path,
        scope: &'a crate::flow_relay::HeadScope,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Value, PreflightError>> + Send + 'a>,
    > {
        self.as_ref().scoped_describe(module, cwd, scope)
    }

    fn scoped_catalog<'a>(
        &'a self,
        module: &'a str,
        cwd: &'a Path,
        request: Value,
        scope: &'a crate::flow_relay::HeadScope,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Value, PreflightError>> + Send + 'a>,
    > {
        self.as_ref().scoped_catalog(module, cwd, request, scope)
    }

    fn step_declaration<'a>(
        &'a self,
        module: &'a str,
        cwd: &'a Path,
        preset: &'a str,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<StepDeclaration, PreflightError>> + Send + 'a>,
    > {
        self.as_ref().step_declaration(module, cwd, preset)
    }
}

/// Core's own manifest for its tool item: computed in-process from the same
/// catalog answer core serves Broca, so it can never differ from what
/// Broca's fetch of core returns.
pub fn core_manifest(
    modules: &[Value],
    kind: SessionKind,
) -> Result<Vec<ComposedTool>, PreflightError> {
    Ok(core_catalog(modules, kind)?.0.tools)
}

/// Core's own manifest for a tool item of an accepted plan. Core refuses a Fonso's preset
/// to everyone but its runner, itself included, so a page about the Fonso reads it here.
pub fn planned_core_manifest(
    modules: &[Value],
    preset: &str,
    params: &Map<String, Value>,
) -> Result<super::preflight::Manifest, PreflightError> {
    let served = crate::forwarding_provider::ServedTools::from_catalog_modules(modules);
    let answer = crate::forwarding_provider::answer_catalog(
        &json!({"preset": preset, "params": params}),
        &served,
    )
    .map_err(|body| PreflightError::Refused {
        module: CORE_PROVIDER.to_owned(),
        temporary: super::preflight::refusal_retry_class(body.detail.as_ref()),
        code: body.code,
        message: body.message,
    })?;
    super::preflight::manifest_from_answer_for_preset(CORE_PROVIDER, &answer, Some(preset))
}

fn core_catalog(
    modules: &[Value],
    kind: SessionKind,
) -> Result<(super::preflight::Manifest, Option<String>), PreflightError> {
    let item = kind.core_tool_item();
    let served = crate::forwarding_provider::ServedTools::from_catalog_modules(modules);
    let refused = |body: subc_protocol::ErrorBody| PreflightError::Refused {
        module: CORE_PROVIDER.to_owned(),
        temporary: super::preflight::refusal_retry_class(body.detail.as_ref()),
        code: body.code,
        message: body.message,
    };
    let default = crate::forwarding_provider::answer_catalog(&json!({"params":{}}), &served)
        .map_err(refused)?;
    let default = manifest_from_answer(CORE_PROVIDER, &default)?;
    let preset = item
        .preset
        .filter(|preset| default.presets.contains(preset));
    let Some(preset) = preset else {
        return Ok((default, None));
    };
    let answer = crate::forwarding_provider::answer_catalog(
        &json!({"preset": preset, "params": Value::Object(item.params)}),
        &served,
    )
    .map_err(refused)?;
    Ok((
        super::preflight::manifest_from_answer_for_preset(CORE_PROVIDER, &answer, Some(&preset))?,
        Some(preset),
    ))
}

/// Why a session's plan could not be composed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ComposeError {
    /// No confirmed tool provider offers repository reads, so a worker cannot
    /// inspect its checkout and the launch must fail.
    NoRepositoryProvider,
    Preflight(PreflightError),
    PersonaCapabilityUnserved {
        capability: String,
    },
    /// Neither a tool nor a module's hooks meet a mandatory capability.
    RequiredCapabilityUnserved(super::required::Unserved),
}

impl std::fmt::Display for ComposeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NoRepositoryProvider => write!(
                f,
                "no tool-provider/v1 provider offers code.read/v1 on this daemon"
            ),
            Self::Preflight(error) => write!(f, "{error}"),
            Self::PersonaCapabilityUnserved { capability } => {
                super::persona_tools::display_unserved(capability, f)
            }
            Self::RequiredCapabilityUnserved(unserved) => {
                write!(f, "{}", unserved.message())
            }
        }
    }
}

impl ComposeError {
    /// Why a quick session, a sidekick or a review seat didn't start: its plan
    /// needs a module that the person allowed and that chats wait for.
    pub fn not_started(&self) -> String {
        match self {
            Self::RequiredCapabilityUnserved(unserved) => unserved.not_started(),
            other => other.to_string(),
        }
    }

    /// Whether the same start can work a little later without a change.
    pub fn may_start_later(&self) -> bool {
        match self {
            Self::RequiredCapabilityUnserved(unserved) => unserved.retryable(),
            // The time ran out while providers were asked, so none gave a
            // definite answer.
            Self::Preflight(PreflightError::RetryExhausted { .. }) => true,
            Self::Preflight(error) => error.is_retryable(),
            _ => false,
        }
    }
}

/// Preflight providers by their advertised contracts and compose the session.
/// Repository reads are required; context and public searches are optional.
pub async fn compose_session<P: PreflightPort>(
    runner_module: &str,
    preflighter: &Preflighter<P>,
    modules: &[Value],
    cwd: &Path,
    kind: SessionKind,
    core_text: super::plan::PlanItem,
    runner_capabilities: RunnerCapabilities,
    refresh: bool,
) -> Result<PlanSpec, ComposeError> {
    compose_session_with_worker_params(
        runner_module,
        preflighter,
        modules,
        cwd,
        kind,
        core_text,
        runner_capabilities,
        refresh,
        None,
        false,
        None,
    )
    .await
}

/// A runner-hosted head's compaction gate: the runner module hosting the
/// head, and the benchmarked pairs consulted for it. Production passes
/// [`super::plan::HEAD_COMPACTION_BENCHMARKED`]; tests pass their own list
/// for a test-only listed pair.
#[derive(Debug, Clone, Copy)]
pub struct HeadCompaction<'a> {
    pub runner_module: &'a str,
    pub benchmarked: &'a [(&'a str, &'a str)],
}

/// Extra worker policy params are resolved once by core, before preflight.
/// The provider sees exactly the same params at preflight and at plan fetch.
///
/// `workers_compaction` opts mason workers into the compacting Magic Context
/// preflight. `head_compaction` does the same for a head hosted by a runner
/// (composed when core adopts or prepares the head onto that runner): the
/// head's preset carries `params {compacting: true}` and the plan gains Magic
/// Context's compaction item, but only for a benchmarked pair
/// ([`super::plan::HEAD_COMPACTION_BENCHMARKED`]) while both sides still declare
/// the capabilities. Every other head keeps the plain plan however the flags
/// are set.
pub async fn compose_session_with_worker_params<P: PreflightPort>(
    runner_module: &str,
    preflighter: &Preflighter<P>,
    modules: &[Value],
    cwd: &Path,
    kind: SessionKind,
    core_text: super::plan::PlanItem,
    runner_capabilities: RunnerCapabilities,
    refresh: bool,
    worker_params: Option<Value>,
    workers_compaction: bool,
    head_compaction: Option<HeadCompaction<'_>>,
) -> Result<PlanSpec, ComposeError> {
    compose_session_with_worker_params_until(
        runner_module,
        preflighter,
        modules,
        cwd,
        kind,
        core_text,
        runner_capabilities,
        refresh,
        worker_params,
        workers_compaction,
        head_compaction,
        launch_preflight_deadline(),
    )
    .await
}

pub async fn compose_session_with_worker_params_until<P: PreflightPort>(
    runner_module: &str,
    preflighter: &Preflighter<P>,
    modules: &[Value],
    cwd: &Path,
    kind: SessionKind,
    core_text: super::plan::PlanItem,
    runner_capabilities: RunnerCapabilities,
    refresh: bool,
    worker_params: Option<Value>,
    workers_compaction: bool,
    head_compaction: Option<HeadCompaction<'_>>,
    deadline: tokio::time::Instant,
) -> Result<PlanSpec, ComposeError> {
    let left_out = super::step_transform::LeftOut::default();
    let attempt = || async {
        preflighter.reset_required_fetches();
        let result = compose_session_once(
            runner_module,
            preflighter,
            modules,
            cwd,
            kind,
            core_text.clone(),
            runner_capabilities,
            refresh,
            worker_params.clone(),
            workers_compaction,
            head_compaction,
            deadline,
            &left_out,
        )
        .await;
        match preflighter.required_fetch_error() {
            Some(error) => Err(ComposeError::Preflight(error)),
            None => result,
        }
    };
    let composed = if preflighter.left_out.repeats_attempts() {
        attempt().await
    } else {
        retry_preflight_until(deadline, attempt).await
    };
    name_unanswered_capability(preflighter, modules, composed)
}

/// When the time ran out on a module whose hooks a mandatory capability needs,
/// refuse with the capability instead of the module's failed request.
fn name_unanswered_capability<T, P: PreflightPort>(
    preflighter: &Preflighter<P>,
    modules: &[Value],
    composed: Result<T, ComposeError>,
) -> Result<T, ComposeError> {
    if !matches!(composed, Err(ComposeError::Preflight(_))) {
        return composed;
    }
    let required = &preflighter.required_capabilities;
    let unserved = preflighter
        .unavailable_provider()
        .filter(|(_, stage)| *stage == super::step_transform::TRANSFORM_DECLARE)
        .and_then(|(module, _)| {
            let mut tags = required.tags.iter().filter(|_| required.wait);
            let needed = tags
                .find(|tag| super::step_transform::offering(modules, tag) == Some(module.as_str()));
            let tag = needed.cloned().or_else(|| {
                let mut waited_for = preflighter.hook_policy.waited_for();
                waited_for
                    .any(|waited_for| waited_for == module)
                    .then(|| super::module_hooks::policy::required_tag(&module))
            })?;
            Some(
                super::required::Unserved::new(&tag)
                    .by(&module)
                    .because(super::required::UnservedReason::NotAnswering),
            )
        });
    match unserved {
        Some(unserved) => Err(ComposeError::RequiredCapabilityUnserved(unserved)),
        None => composed,
    }
}

/// Add the step-transform items to a plan whose tools are final, and refuse a
/// worker's plan that misses a capability it inherits.
async fn add_step_transforms<P: PreflightPort>(
    preflighter: &Preflighter<P>,
    providers: &[Value],
    modules: &[Value],
    cwd: &Path,
    kind: SessionKind,
    spec: &mut PlanSpec,
    awaited: std::collections::BTreeSet<String>,
    allowed: AllowedModules,
    deadline: tokio::time::Instant,
    left_out: &super::step_transform::LeftOut,
) -> Result<(), ComposeError> {
    use super::required::{acts_on_files, check_inherited, tools_meet};

    let policy = &preflighter.hook_policy;
    let waited_for: std::collections::BTreeSet<&str> = policy.waited_for().collect();
    let runner = spec.runner_capabilities.hook_groups();
    let required = &preflighter.required_capabilities;
    let inherits = kind != SessionKind::Head;
    let tags: Vec<String> = if inherits && !acts_on_files(spec) {
        Vec::new()
    } else {
        let unmet = required.tags.iter().filter(|tag| !tools_meet(spec, tag));
        unmet.cloned().collect()
    };
    let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
    let composed = super::step_transform::compose(
        preflighter,
        providers,
        cwd,
        kind,
        spec.runner_capabilities.step_hooks,
        runner,
        &super::step_transform::Needs {
            tags: tags.iter().map(String::as_str).collect(),
            wait: required.wait,
            waited_for: waited_for.clone(),
            new_chat: allowed == AllowedModules::NewChat,
            accepted: &required.accepted_hooks,
            awaited,
            // Such a call must end before the whole composition's time does.
            limit: Some(remaining.saturating_sub(PREFLIGHT_WATCHDOG_MARGIN)),
        },
        left_out,
    )
    .await;
    // A module without tools shows only here whether it answers. A refresh keeps
    // the hooks of one that doesn't.
    for module in super::step_transform::providers(providers) {
        if !super::preflight::catalog_claims_tool_provider(modules, module) {
            let reason = composed.omissions.get(module).map(|left| left.reason);
            let observation = match reason {
                Some(super::required::UnservedReason::NotAnswering) => {
                    super::provider::ProviderObservation::Unavailable {
                        stage: super::step_transform::TRANSFORM_DECLARE,
                        error: "rule=no_declaration".into(),
                    }
                }
                _ => super::provider::ProviderObservation::Available,
            };
            spec.provider_observations
                .insert(module.to_owned(), observation);
        }
    }
    spec.step_transform_items = composed.items;
    spec.step_transform_omissions = composed.omissions;
    spec.module_hooks = super::module_hooks::PlanHooks {
        policy: Some(policy.clone()),
        runner,
        program_tools: super::module_hooks::program_tools(modules),
        missing: None,
    };
    for module in waited_for {
        check_allowed(spec, modules, module)?;
    }
    if inherits && !tags.is_empty() {
        check_inherited(preflighter, spec, modules, cwd, &tags).await?;
    }
    Ok(())
}

/// What a composition does about the modules that the person allowed and that
/// chats wait for.
#[derive(Clone, Copy, PartialEq, Eq)]
enum AllowedModules {
    /// Wait for their answer, then refuse the plan.
    NewChat,
    /// Refuse the plan at once: the running chat keeps the one it has.
    Refresh,
}

/// Every plan needs an allowed module that chats wait for, as if each persona
/// named it. A module that declares nothing for this kind of session has
/// nothing to wait for.
fn check_allowed(spec: &PlanSpec, modules: &[Value], module: &str) -> Result<(), ComposeError> {
    use super::required::{hooks_meet, Unserved, UnservedReason};

    let tag = super::module_hooks::policy::required_tag(module);
    let unserved = match hooks_meet(spec, modules, &tag) {
        Some(Ok(())) => return Ok(()),
        Some(Err(unserved)) if unserved.reason == Some(UnservedReason::NothingDeclared) => {
            return Ok(());
        }
        Some(Err(unserved)) => unserved,
        // Only running modules are listed here. One that crashed answers when it
        // runs again, but not when its list can't be read.
        None => {
            let policy = spec.module_hooks.policy.as_ref();
            let unreadable = policy.is_some_and(|policy| policy.is_unreadable(module));
            Unserved::new(&tag).by(module).because(if unreadable {
                UnservedReason::AnswerUnusable
            } else {
                UnservedReason::NotAnswering
            })
        }
    };
    Err(ComposeError::RequiredCapabilityUnserved(unserved))
}

/// Add the hooks that a catalog role's worker inherits from its Fonso, those of the
/// modules that the person allowed, and those of the module that compacts its chat.
/// Its plan holds no other step transforms.
pub(crate) async fn add_catalog_worker_hooks<P: PreflightPort>(
    preflighter: &Preflighter<P>,
    modules: &[Value],
    cwd: &Path,
    spec: &mut PlanSpec,
    refresh: bool,
    deadline: tokio::time::Instant,
) -> Result<(), ComposeError> {
    let tags = &preflighter.required_capabilities.tags;
    let foreign: std::collections::BTreeSet<_> = preflighter
        .hook_policy
        .foreign()
        .map(|(module, _)| module)
        .collect();
    let compactor = spec
        .compaction_item
        .as_ref()
        .map(|item| item.provider.clone());
    if tags.is_empty() && foreign.is_empty() && compactor.is_none() {
        return Ok(());
    }
    // As in a built-in worker's plan, a new session waits for the hooks of the
    // module that compacts it.
    let awaited: std::collections::BTreeSet<_> = compactor
        .iter()
        .filter(|_| preflighter.require_complete_fetches)
        .cloned()
        .collect();
    let providers: Vec<_> = modules
        .iter()
        .filter(|entry| {
            let module = entry["module_id"].as_str();
            module.is_some_and(|module| {
                foreign.contains(module) || compactor.as_deref() == Some(module)
            }) || tags.iter().any(|tag| {
                super::step_transform::offering(std::slice::from_ref(entry), tag).is_some()
            })
        })
        .cloned()
        .collect();
    let allowed = if refresh {
        AllowedModules::Refresh
    } else {
        AllowedModules::NewChat
    };
    let left_out = Default::default();
    let bare = &*spec;
    let composed = retry_preflight_until(deadline, || async {
        preflighter.reset_required_fetches();
        let mut spec = bare.clone();
        let result = add_step_transforms(
            preflighter,
            &providers,
            modules,
            cwd,
            SessionKind::Worker,
            &mut spec,
            awaited.clone(),
            allowed,
            deadline,
            &left_out,
        )
        .await;
        match preflighter.required_fetch_error() {
            Some(error) => Err(ComposeError::Preflight(error)),
            None => result.map(|()| spec),
        }
    })
    .await;
    let mut composed = name_unanswered_capability(preflighter, modules, composed)?;
    if let Some(compactor) = compactor {
        composed
            .step_transform_items
            .sort_by_key(|item| item.item.provider != compactor);
    }
    *spec = composed;
    Ok(())
}

/// Add the hooks of the modules that the person allowed to a plan that is
/// otherwise composed without step transforms. CortexKit's own modules don't
/// come into the plan by this. A `new_chat` waits for a module that it can't go
/// without; every other composition is refused at once.
pub async fn add_allowed_modules<P: PreflightPort>(
    preflighter: &Preflighter<P>,
    modules: &[Value],
    cwd: &Path,
    kind: SessionKind,
    spec: &mut PlanSpec,
    new_chat: bool,
    deadline: tokio::time::Instant,
) -> Result<(), ComposeError> {
    let policy = &preflighter.hook_policy;
    let foreign: std::collections::BTreeSet<_> =
        policy.foreign().map(|(module, _)| module).collect();
    if foreign.is_empty() {
        return Ok(());
    }
    let providers: Vec<_> = modules
        .iter()
        .filter(|entry| {
            let module = entry["module_id"].as_str();
            module.is_some_and(|module| foreign.contains(module))
        })
        .cloned()
        .collect();
    let allowed = if new_chat {
        AllowedModules::NewChat
    } else {
        AllowedModules::Refresh
    };
    let left_out = Default::default();
    let bare = &*spec;
    let attempt = || async {
        preflighter.reset_required_fetches();
        let mut spec = bare.clone();
        let result = add_step_transforms(
            preflighter,
            &providers,
            modules,
            cwd,
            kind,
            &mut spec,
            Default::default(),
            allowed,
            deadline,
            &left_out,
        )
        .await;
        match preflighter.required_fetch_error() {
            Some(error) => Err(ComposeError::Preflight(error)),
            None => result.map(|()| spec),
        }
    };
    let composed = if new_chat {
        retry_preflight_until(deadline, attempt).await
    } else {
        attempt().await
    };
    *spec = name_unanswered_capability(preflighter, modules, composed)?;
    Ok(())
}

pub async fn retry_preflight_until<T, F, Fut>(
    deadline: tokio::time::Instant,
    fetch: F,
) -> Result<T, ComposeError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, ComposeError>>,
{
    retry_preflight_with_first_deadline(None, deadline, fetch).await
}

pub(super) async fn retry_preflight_with_first_deadline<T, F, Fut>(
    mut first_deadline: Option<tokio::time::Instant>,
    deadline: tokio::time::Instant,
    mut fetch: F,
) -> Result<T, ComposeError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, ComposeError>>,
{
    // Plan composition only reads catalogs. Keep the caller waiting rather than
    // turning an unknown read outcome into a permanent initial-prompt failure.
    // One budget covers discovery, queueing, all attempts and their backoff.
    let started = tokio::time::Instant::now();
    let mut attempts = 0;
    let mut last_cause = None;
    loop {
        let first = first_deadline.take();
        if first.is_none() && tokio::time::Instant::now() >= deadline {
            break;
        }
        attempts += 1;
        match tokio::time::timeout_at(first.unwrap_or(deadline), fetch()).await {
            Ok(Err(ComposeError::Preflight(error))) if error.is_retryable() => {
                eprintln!(
                    "[preflight] launch preparation pending after attempt {attempts}: {error}"
                );
                last_cause = Some(error);
            }
            Ok(result) => return result,
            Err(_) if first.is_some() => {}
            Err(_) => break,
        }
        let backoff = LAUNCH_PREFLIGHT_BACKOFF[(attempts - 1).min(2)];
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            break;
        }
        tokio::time::sleep(backoff.min(remaining)).await;
    }
    Err(ComposeError::Preflight(PreflightError::RetryExhausted {
        attempts,
        elapsed_ms: started.elapsed().as_millis(),
        last_cause: Box::new(last_cause.unwrap_or(PreflightError::Timeout {
            module: "tool providers".into(),
            stage: "plan composition",
            elapsed_ms: started.elapsed().as_millis(),
        })),
    }))
}

/// Retry one read-only startup step, not the surrounding plan or runner send.
/// The caller's setup deadline also bounds each in-flight attempt.
pub async fn retry_startup_read<T, E, F, Fut>(
    deadline: tokio::time::Instant,
    mut read: F,
    pending: impl Fn(&E) -> bool,
) -> Result<T, E>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, E>>,
{
    let mut backoff = LAUNCH_PREFLIGHT_BACKOFF
        .into_iter()
        .chain(std::iter::repeat(LAUNCH_PREFLIGHT_BACKOFF[2]));
    loop {
        let result = read().await;
        let delay = backoff.next().expect("startup backoff repeats");
        if !result.as_ref().is_err_and(&pending) || tokio::time::Instant::now() + delay >= deadline
        {
            return result;
        }
        tokio::time::sleep(delay).await;
    }
}

async fn connect_preflight<T, F, Fut>(
    startup_deadline: Option<tokio::time::Instant>,
    mut connect: F,
) -> Result<T, subc_client_rs::consumer::ConsumerError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, subc_client_rs::consumer::ConsumerError>>,
{
    use subc_client_rs::consumer::ConsumerError;
    let eof = |error: &ConsumerError| {
        matches!(error,
        ConsumerError::Auth { source, .. } if super::transport::eof_before_server_proof(source))
    };
    if let Some(deadline) = startup_deadline {
        retry_startup_read(deadline, connect, |error| {
            eof(error)
                || match error {
                    ConsumerError::Connect { source, .. } => {
                        match source
                            .get_ref()
                            .and_then(|error| error.downcast_ref::<subc_client_rs::ClaimError>())
                        {
                            Some(claim) => matches!(
                                claim,
                                subc_client_rs::ClaimError::Unavailable
                                    | subc_client_rs::ClaimError::Timeout
                            ),
                            None => source.kind() == std::io::ErrorKind::ConnectionRefused,
                        }
                    }
                    _ => false,
                }
        })
        .await
    } else {
        super::transport::retry_handshake(&mut connect, eof).await
    }
}

async fn compose_session_once<P: PreflightPort>(
    runner_module: &str,
    preflighter: &Preflighter<P>,
    modules: &[Value],
    cwd: &Path,
    kind: SessionKind,
    core_text: super::plan::PlanItem,
    runner_capabilities: RunnerCapabilities,
    refresh: bool,
    worker_params: Option<Value>,
    workers_compaction: bool,
    head_compaction: Option<HeadCompaction<'_>>,
    deadline: tokio::time::Instant,
    left_out: &super::step_transform::LeftOut,
) -> Result<PlanSpec, ComposeError> {
    let mut runner_capabilities = runner_capabilities;
    runner_capabilities.declares_compaction =
        super::admission::catalog_advertises_compaction(modules, runner_module);
    if !runner_capabilities.declares_compaction && (workers_compaction || head_compaction.is_some())
    {
        tracing::warn!(
            runner_module,
            "plan_compaction_omitted reason=runner_missing_compaction_runner_v1"
        );
    }
    let mason_codemode = kind == SessionKind::Worker
        && core_text.params.get("role").and_then(Value::as_str) == Some("mason");
    let mason_compaction = workers_compaction && mason_codemode;
    let check_worker_compaction = mason_compaction && runner_capabilities.declares_compaction;
    let repository_kind = if preflighter.read_only_repository {
        SessionKind::Reader
    } else {
        kind
    };
    let aft_params = match worker_params
        .clone()
        .unwrap_or_else(|| repository_kind.aft_params())
    {
        Value::Object(params) => params,
        _ => Map::new(),
    };
    let composition_params = json!({
        "kind": format!("{kind:?}"),
        "read_only_repository":preflighter.read_only_repository,
        "runner_capabilities": format!("{runner_capabilities:?}"),
        "core_text": core_text.params,
        "worker_params": worker_params,
        "workers_compaction": workers_compaction,
        "head_compaction": head_compaction.map(|gate| (gate.runner_module, gate.benchmarked)),
    });
    let context_provider = super::context_provider::select(
        modules,
        &preflighter.cache,
        preflighter.key(
            runner_module,
            cwd,
            kind.role_preset(),
            composition_params
                .as_object()
                .expect("composition params object"),
        ),
        |message| eprintln!("{message}"),
    );
    // Context tools need not carry repository-tool tags, so preflight them separately.
    let repository_modules: Vec<_> = modules
        .iter()
        .filter(|module| !super::context_provider::claims(module))
        .cloned()
        .collect();
    let mut providers = Vec::new();
    let mut observations: super::provider::ProviderObservations = modules
        .iter()
        .filter_map(|module| {
            let id = module["module_id"].as_str()?;
            let observation =
                if context_provider.is_none() && super::context_provider::claims(module) {
                    super::provider::ProviderObservation::Unavailable {
                        stage: "composition",
                        error: "rule=multiple_compaction_providers".into(),
                    }
                } else {
                    super::preflight::missing_tool_provider_claim(modules, id)
                        .map_or(super::provider::ProviderObservation::Available, |missing| {
                            missing.observation()
                        })
                };
            Some((id.to_owned(), observation))
        })
        .collect();
    observations.insert(
        CORE_PROVIDER.to_owned(),
        super::provider::ProviderObservation::Available,
    );
    let mut first_error = None;
    // Discovery and manifest reads run beneath a worker's first send; boxing
    // them keeps their futures out of this frame.
    let discovered = crate::heap_future::heap_future(|| {
        super::capability::discover_with_observations(
            preflighter,
            &repository_modules,
            cwd,
            repository_kind.aft_preset(),
            &aft_params,
            refresh,
            &mut observations,
            runner_capabilities.declares_delivery_order,
        )
    })
    .await;
    for provider in discovered {
        match provider {
            Ok(provider) => providers.push(provider),
            Err(error) => {
                if !preflighter.left_out.explains(&error) {
                    eprintln!("[preflight] provider discovery failed: {error}");
                }
                first_error.get_or_insert(error);
            }
        }
    }
    let served = providers
        .iter()
        .find(|provider| provider.has(super::capability::REPOSITORY_READ));
    // No head plan composes without repository tools. A refresh during the
    // provider's restart uses the ones the runner already accepted.
    let retained = preflighter
        .accepted_head
        .as_ref()
        .filter(|_| served.is_none())
        .and_then(|head| head.repository(&observations));
    let repository = served.or(retained.as_ref()).ok_or_else(|| {
        first_error
            .map(ComposeError::Preflight)
            .unwrap_or(ComposeError::NoRepositoryProvider)
    })?;
    let mut context_provider_compacting = false;
    if preflighter.read_only_repository && repository.preset.as_deref() != Some("reader") {
        return Err(ComposeError::NoRepositoryProvider);
    }
    let mut context_provider_preset = None;
    let context_manifest = if let Some(provider) = context_provider {
        let discovery =
            crate::heap_future::heap_future(|| preflighter.discovery(modules, provider, cwd)).await;
        if discovery == Ok(Discovery::Confirmed) {
            let provider_compacts = preflighter
                .cache
                .role_supports(provider, super::plan::COMPACTING_PREFLIGHT_CAPABILITY);
            let empty = Map::new();
            let default = crate::heap_future::heap_future(|| {
                preflighter.manifest(provider, cwd, "", &empty, refresh)
            })
            .await;
            if check_worker_compaction && provider_compacts {
                default
                    .as_ref()
                    .map_err(|error| ComposeError::Preflight(error.clone()))?;
            }
            context_provider_preset = default.as_ref().ok().and_then(|default| {
                preflighter
                    .listed_preset(provider, default, kind.context_provider_preset())
                    .map(str::to_owned)
            });
            let compacting_session = mason_compaction
                || head_compaction.is_some_and(|gate| {
                    kind == SessionKind::Head
                        && gate.benchmarked.contains(&(gate.runner_module, provider))
                });
            context_provider_compacting = context_provider_preset.is_some()
                && compacting_session
                && runner_capabilities.declares_compaction
                && provider_compacts;
            // A session that asked for compaction and didn't get it says which
            // check refused, so a missing compaction item is never silent.
            if compacting_session && !context_provider_compacting {
                let advertised = preflighter
                    .cache
                    .role_description(provider)
                    .map(|description| description.capabilities)
                    .unwrap_or_default();
                tracing::warn!(
                    provider,
                    runner_module,
                    preset_listed = context_provider_preset.is_some(),
                    runner_declares = runner_capabilities.declares_compaction,
                    provider_compacts,
                    ?advertised,
                    "plan_compaction_omitted reason=gate_refused"
                );
            }
            let params = super::plan::context_provider_params(context_provider_compacting);
            match if let Some(preset) = context_provider_preset.as_deref() {
                crate::heap_future::heap_future(|| {
                    preflighter.manifest(
                        provider,
                        cwd,
                        preset,
                        params.as_object().expect("context provider params object"),
                        refresh,
                    )
                })
                .await
            } else {
                default
            } {
                Ok(manifest) => Some(ContextProviderManifest {
                    module: provider.to_owned(),
                    tools: manifest.for_classic(modules, provider).tools,
                }),
                Err(error) if check_worker_compaction && context_provider_compacting => {
                    return Err(ComposeError::Preflight(error));
                }
                Err(error) => {
                    observations.insert(
                        provider.to_owned(),
                        super::provider::ProviderObservation::failed("tool.catalog", &error),
                    );
                    None
                }
            }
        } else {
            let observation = match discovery {
                Ok(Discovery::MissingClaim(missing)) => missing.observation(),
                Ok(Discovery::Unconfirmed) => super::provider::ProviderObservation::Refused {
                    stage: "discovery",
                    error: "rule=tool_provider_confirmation_required".into(),
                },
                Err(error) if check_worker_compaction => {
                    return Err(ComposeError::Preflight(error))
                }
                Err(error) => super::provider::ProviderObservation::failed("role.describe", &error),
                Ok(Discovery::Confirmed) => unreachable!(),
            };
            observations.insert(provider.to_owned(), observation);
            None
        }
    } else {
        None
    };
    let (core, core_preset) = core_catalog(modules, kind).map_err(ComposeError::Preflight)?;
    let core_fingerprint = core.fingerprint();
    let mut spec = session_spec(
        kind,
        core_text,
        &Manifests {
            core: core.tools,
            aft: Some(repository.manifest.tools.clone()),
            context_provider: context_manifest,
            context_provider_compacting,
        },
        runner_capabilities,
    );
    spec.provider_observations = observations;
    if kind == SessionKind::Head {
        super::tool_definitions::add(
            &mut spec.tool_definitions,
            CORE_PROVIDER,
            &core.catalog_tools,
        );
        super::tool_definitions::add(
            &mut spec.tool_definitions,
            &repository.module,
            &repository.manifest.catalog_tools,
        );
    }
    if kind == SessionKind::Head && runner_capabilities.declares_tool_upfront {
        if let Some(item) = spec
            .tool_items
            .iter()
            .find(|item| Some(item.item.provider.as_str()) == context_provider)
        {
            // A head's context tools (memory, notes, history search) load up
            // front: every tool the capability-selected context provider
            // composed for this head, whatever that provider names them.
            let names: Vec<String> = item.tools.iter().map(|tool| tool.name.clone()).collect();
            if !names.is_empty() {
                spec.tool_upfront.insert(item.item.provider.clone(), names);
            }
        }
    }
    // The runner renders context reminders from the templates its plan
    // sender carries. Give that sender the verified templates the provider
    // advertised; without them every template send is refused as unknown.
    if let Some((provider, advertised)) = context_provider.and_then(|provider| {
        preflighter
            .cache
            .reminder_sender(provider)
            .map(|sender| (provider, sender))
    }) {
        for sender in &mut spec.senders {
            if sender.module == provider {
                sender.templates = advertised.templates.clone();
            }
        }
    }
    // The apps send as the one module declaring `app-server/v1`, not as the
    // session's hosting runner. Only heads let app sends start or interrupt runs.
    let mut app_server_state = preflighter.app_server_state.clone();
    let app_selection = app_server_state.resolve(
        modules,
        &preflighter.app_server_session,
        kind,
        crate::clock::now_ms(),
    );
    let app_server = app_selection.module.as_deref();
    if let Some(app_server) = app_server.filter(|_| runner_capabilities.declares_delivery_order) {
        if !spec
            .senders
            .iter()
            .any(|sender| sender.module == app_server)
        {
            let mut sender = cortexkit_role_llm_runner::delivery_order::PlanSender::new(app_server);
            if kind == SessionKind::Head {
                sender = sender.with_idle_start().with_interrupt();
            }
            spec.senders.insert(0, sender);
        }
        // The apps resend an unconfirmed message for up to 47 hours, so after
        // they switch, a retry of a message first sent through thalamus-harness
        // arrives from the app server. On a runner that declares
        // `sender_succession`, the app server succeeds thalamus-harness, so that
        // retry matches the original instead of landing twice. It grants the app
        // server nothing on thalamus-harness's behalf.
        if runner_capabilities.declares_sender_succession {
            if let Some(sender) = spec
                .senders
                .iter_mut()
                .find(|sender| sender.module == app_server)
            {
                sender.succeeds = Some(super::plan::RETIRED_APP_SENDER.to_owned());
            }
        }
    }
    // A runner that declares `app_readers` lets only the modules a plan names
    // read the session (beside its owner and the session's senders for their
    // own sends). Name the `app-server/v1` declarer and the context provider
    // whose tools read the session's history.
    if runner_capabilities.declares_app_readers {
        let context_on_plan = context_provider.filter(|provider| {
            spec.tool_items
                .iter()
                .any(|item| item.item.provider == *provider)
        });
        for reader in [app_server, context_on_plan].into_iter().flatten() {
            if !spec.readers.iter().any(|named| named == reader) {
                spec.readers.push(reader.to_owned());
            }
        }
    }
    app_server_state.finish(&mut spec, &app_selection);
    // Only the capability-selected app server carries the person's words.
    for sender in &mut spec.senders {
        sender.person =
            runner_capabilities.declares_call_yield && Some(sender.module.as_str()) == app_server;
    }
    // Only user-facing heads receive rich-UI teaching, and only when their
    // hosting runner advertises rich_ui_stamp. Workers and readers never do.
    if kind == SessionKind::Head && runner_capabilities.declares_rich_ui_stamp {
        if let Some(item) = super::capability::discover_rich_ui_with_log(
            preflighter,
            modules,
            cwd,
            kind.role_preset(),
            refresh,
            &mut spec.provider_observations,
            &mut spec.unavailable_system_text,
            |message| eprintln!("{message}"),
        )
        .await
        {
            spec.system_text_items.push(item);
        }
    }
    spec.shell_takes_runon = repository.manifest.shell_takes_runon();
    if let Some(Value::Object(params)) = worker_params {
        if let Some(item) = spec
            .tool_items
            .iter_mut()
            .find(|item| item.item.provider == AFT_PROVIDER)
        {
            item.item.params = params;
        }
    }
    // Providers declaring code.read/v1 keep the same role policies and text
    // items; replacement repository providers change only the module identity.
    for item in &mut spec.tool_items {
        if item.item.provider == AFT_PROVIDER {
            if preflighter.read_only_repository {
                item.item.preset = Some("reader".into());
                item.item.params = repository_kind.aft_params().as_object().unwrap().clone();
            }
            item.item.provider = repository.module.clone();
        }
    }
    for item in &mut spec.system_text_items {
        if item.provider == AFT_PROVIDER {
            if preflighter.read_only_repository {
                item.preset = Some("reader".into());
            }
            item.provider = repository.module.clone();
        }
    }
    spec.retain_provider_preset(&repository.module, repository.preset.as_deref());
    if let Some(provider) = context_provider {
        spec.retain_provider_preset(provider, context_provider_preset.as_deref());
    }
    spec.retain_provider_preset(CORE_PROVIDER, core_preset.as_deref());
    for tool in &mut spec.tool_items {
        tool.item.params = preflighter.catalog_params(&tool.item.provider, &tool.item.params);
    }
    // Repository and context tools already have their own requests. A plan
    // cannot give a second tool item to the same provider.
    let capability_modules: Vec<_> = repository_modules
        .into_iter()
        .filter(|module| module["module_id"] != repository.module.as_str())
        .collect();
    if kind == SessionKind::Head {
        let basal_registered = modules.iter().any(|module| module["module_id"] == "basal");
        if basal_registered && !crate::flow_approvals::basal_owns_approvals(modules) {
            return Err(ComposeError::Preflight(PreflightError::Refused {
                module: "basal".into(),
                code: crate::flow_approvals::CAPABILITY_REQUIRED.into(),
                message: crate::flow_approvals::CAPABILITY_REQUIRED_MESSAGE.into(),
                temporary: None,
            }));
        }
        if basal_registered {
            add_basal_head_tools(preflighter, &mut spec, modules, cwd).await?;
        } else if let Some(provider) = super::capability::discover_head_codemode(
            preflighter,
            &capability_modules,
            cwd,
            refresh,
            &mut spec.provider_observations,
            |line| eprintln!("{line}"),
        )
        .await
        {
            let mut item = capability_tool_item(
                kind,
                &provider,
                &[crate::persona::tool_gate::CODEMODE_CAPABILITY],
            );
            item.item.optional = runner_capabilities.declares_optional_tools;
            // The codemode provider writes the head's guidance for its own tool,
            // so core's head persona carries none. A provider that serves
            // preset-free text also serves it under the head preset, which a
            // runner without `system_text_default` fetches; the preset is dropped
            // later for runners that declare it. The text is optional exactly
            // when the tool item is, so a missing provider drops both.
            let preset = if preflighter.requires_system_text_preset(&provider.module) {
                let default = preflighter
                    .manifest(&provider.module, cwd, "", &Map::new(), true)
                    .await;
                default.as_ref().ok().and_then(|manifest| {
                    preflighter.listed_preset(&provider.module, manifest, kind.role_preset())
                })
            } else {
                super::plan::provides_system_text_default(modules, &provider.module)
                    .then(|| kind.role_preset())
            };
            if let Some(preset) = preset {
                let mut text = super::plan::PlanItem::new(&provider.module, preset, json!({}));
                text.optional = item.item.optional;
                spec.system_text_items.push(text);
            }
            spec.tool_items.push(item);
        }
        if let Some(provider) = super::capability::discover_head_chat_gateway(
            preflighter,
            &capability_modules,
            cwd,
            refresh,
            &mut spec.provider_observations,
            |line| eprintln!("{line}"),
        )
        .await
        {
            let mut item = capability_tool_item(
                kind,
                &provider,
                &[super::capability::CHAT_GATEWAY_CAPABILITY],
            );
            item.item.optional = runner_capabilities.declares_optional_tools;
            spec.tool_items.push(item);
        }
        if let Some(capabilities) = &preflighter.persona_capabilities {
            super::persona_tools::add_to_plan(
                &mut spec,
                capabilities,
                &providers,
                preflighter,
                modules,
                cwd,
                &aft_params,
                refresh,
            )
            .await?;
        }
    }
    // Optional search preflights the same parameter-free catalog as the runner.
    if kind != SessionKind::Head && runner_capabilities.declares_optional_tools {
        let (preset, tags): (&str, &[&str]) = if kind == SessionKind::Worker {
            ("worker", &super::capability::SEARCH_GRANT_CAPABILITIES)
        } else {
            ("reader", &[super::capability::PUBLIC_CODE_SEARCH])
        };
        let searches = super::capability::discover_search_observed(
            preflighter,
            &capability_modules,
            cwd,
            preset,
            tags,
            refresh,
            &mut spec.provider_observations,
            |line| eprintln!("{line}"),
        )
        .await;
        spec.tool_items.extend(direct_search_items(kind, &searches));
    }
    // Only a mason plan wants the codemode item, so only a mason plan that
    // ends up without it has something worth a warning.
    let mut codemode_skip_reason = mason_codemode.then(|| {
        if !runner_capabilities.declares_optional_tools {
            "runner_optional_tools_unsupported"
        } else {
            "basal_unavailable_or_unconfirmed"
        }
    });
    if mason_codemode && runner_capabilities.declares_optional_tools {
        let tag = crate::persona::tool_gate::CODEMODE_CAPABILITY;
        let basal: Vec<_> = capability_modules
            .iter()
            .filter(|module| module["module_id"] == "basal")
            .cloned()
            .collect();
        if !basal.is_empty() {
            codemode_skip_reason = Some("capability_preflight_returned_no_codemode_tools");
        }
        for provider in super::capability::discover_search_observed(
            preflighter,
            &basal,
            cwd,
            kind.role_preset(),
            &[tag],
            refresh,
            &mut spec.provider_observations,
            |line| eprintln!("{line}"),
        )
        .await
        {
            let item = capability_tool_item(kind, &provider, &[tag]);
            if !item.tools.is_empty() {
                spec.tool_items.push(item);
                codemode_skip_reason = None;
            }
        }
    }
    if let Some(reason) = codemode_skip_reason {
        // Each plan needs its own reason for missing codemode, even if earlier plans skipped it too.
        tracing::warn!(
            name: "mason_codemode_item_skipped",
            reason,
            preset = kind.role_preset(),
            "mason_codemode_item_skipped"
        );
    }
    for module in modules
        .iter()
        .filter_map(|entry| entry["module_id"].as_str())
    {
        if prefrontal_core::is_self(&module)
            || !super::preflight::catalog_claims_tool_provider(modules, module)
            || spec
                .tool_items
                .iter()
                .any(|item| item.item.provider == module)
        {
            continue;
        }
        if spec.provider_observations.get(module)
            != Some(&super::provider::ProviderObservation::Available)
        {
            continue;
        }
        let reason = if Some(module) == context_provider {
            "rule=context_provider_tools_require_head_or_compacting_worker"
        } else if providers
            .iter()
            .any(|provider| provider.module == module && provider.manifest.tools.is_empty())
        {
            "no_tools_for_preset_or_classic_call_mode"
        } else if providers.iter().any(|provider| {
            provider.module == module && provider.has(super::capability::REPOSITORY_READ)
        }) {
            "rule=first_repository_provider"
        } else if kind == SessionKind::Head {
            // The configured head can still add a tool item for this provider.
            continue;
        } else {
            "rule=no_selected_tool_capabilities"
        };
        preflighter.log_provider_skip(module, "composition", kind.role_preset(), reason);
    }
    let mut awaited = std::collections::BTreeSet::new();
    if preflighter.require_complete_fetches {
        // A new session waits for its context provider, and for a module whose
        // tools meet a mandatory capability, to say which hooks they need.
        let tags = &preflighter.required_capabilities.tags;
        let meets = |tools: &[ComposedTool]| {
            tools
                .iter()
                .flat_map(|tool| &tool.capabilities)
                .any(|tag| tags.contains(tag))
        };
        awaited.extend(context_provider.map(str::to_owned));
        awaited.extend(
            spec.tool_items
                .iter()
                .map(|item| (&item.item.provider, &item.tools))
                .chain(
                    providers
                        .iter()
                        .map(|provider| (&provider.module, &provider.manifest.tools)),
                )
                .filter(|(_, tools)| meets(tools))
                .map(|(module, _)| module.clone()),
        );
    }
    add_step_transforms(
        preflighter,
        modules,
        modules,
        cwd,
        kind,
        &mut spec,
        awaited,
        // A Fonso's refresh says with the accepted plan that it is one.
        if refresh || preflighter.accepted_head.is_some() {
            AllowedModules::Refresh
        } else {
            AllowedModules::NewChat
        },
        deadline,
        left_out,
    )
    .await?;
    if let Some(owner) = spec.compaction_item.as_ref().map(|item| &item.provider) {
        spec.step_transform_items
            .sort_by_key(|item| item.item.provider != *owner);
    }
    spec.apply_system_text_defaults(modules, preflighter.system_text_preset_required.as_deref());
    preflighter.omit_unsupported_system_text_with_log(
        &mut spec,
        modules,
        runner_module,
        |message| {
            tracing::warn!("{message}");
        },
    );
    // The daemon's provider-manifest capabilities select notice senders, as for
    // the app server. Wait until every tool item has its final provider identity.
    spec.app_server_state = app_server_state;
    spec.apply_session_notice_declarations(
        modules,
        crate::clock::now_ms(),
        kind,
        &repository.module,
    );
    spec.apply_notice_templates(
        providers
            .iter()
            .find(|provider| provider.module == AFT_PROVIDER)
            .map(|aft| (AFT_PROVIDER, aft.manifest.notice_templates.as_slice())),
    );
    spec.provider_fingerprints = preflighter.catalog_fingerprints(
        &spec,
        cwd,
        runner_capabilities.declares_delivery_order
            && super::capability::aft_notice_templates_verified(modules),
    );
    spec.system_text_facts = super::system_text_facts::Context::from_modules(modules);
    if let Some(fingerprint) = core_fingerprint {
        spec.provider_fingerprints
            .insert(CORE_PROVIDER.to_owned(), fingerprint);
    }
    if kind == SessionKind::Head {
        for item in &spec.tool_items {
            if item.item.provider != CORE_PROVIDER && item.item.provider != repository.module {
                super::tool_definitions::add(
                    &mut spec.tool_definitions,
                    &item.item.provider,
                    &preflighter.cached_tool_definitions(&item.item, cwd),
                );
            }
        }
    }
    Ok(spec)
}

mod ability_head;
pub use ability_head::add_ability_head_tool;

/// Add Cerebellum's exact head fetch after core has claimed its tool names.
pub async fn add_cerebellum_head_tools<P: PreflightPort>(
    preflighter: &Preflighter<P>,
    spec: &mut PlanSpec,
    modules: &[Value],
    cwd: &Path,
    admitted: &[String],
) {
    use super::plan::ToolItem;
    use super::provider::ProviderObservation;
    use crate::runner_head_tools::{
        cerebellum_head_observation, CEREBELLUM_HEAD_PROVIDER, CEREBELLUM_HEAD_TOOLS,
    };
    const STAGE: &str = "head browser and computer catalog";
    const PROVIDER: &str = CEREBELLUM_HEAD_PROVIDER;

    let direct: Vec<_> = CEREBELLUM_HEAD_TOOLS
        .iter()
        .copied()
        .filter(|name| {
            admitted.iter().any(|tool| tool.as_str() == *name)
                && !spec
                    .tool_items
                    .iter()
                    .any(|item| item.tools.iter().any(|tool| tool.name == *name))
        })
        .collect();
    let not_admitted = || ProviderObservation::Refused {
        stage: STAGE,
        error: "direct tool not admitted".into(),
    };
    for name in CEREBELLUM_HEAD_TOOLS {
        spec.provider_observations.insert(
            cerebellum_head_observation(name),
            if direct.contains(name) {
                ProviderObservation::Available
            } else {
                not_admitted()
            },
        );
    }
    if direct.is_empty() {
        spec.provider_observations
            .insert(PROVIDER.into(), not_admitted());
        return;
    }
    if let Some(claim) = super::preflight::missing_tool_provider_claim(modules, PROVIDER) {
        preflighter.log_provider_skip(PROVIDER, STAGE, "", "provider_not_ready");
        spec.provider_observations
            .insert(PROVIDER.into(), claim.observation());
        return;
    }
    let entry = modules
        .iter()
        .find(|entry| entry["module_id"] == PROVIDER)
        .expect("claimed provider");
    if entry["ready"] == false {
        preflighter.log_provider_skip(PROVIDER, STAGE, "", "provider_not_ready");
        spec.provider_observations.insert(
            PROVIDER.into(),
            ProviderObservation::Unavailable {
                stage: STAGE,
                error: "provider_not_ready".into(),
            },
        );
        return;
    }
    // Cerebellum has no presets. `tools` describes the head's context and
    // `direct` selects the tools returned to the runner.
    let item = cerebellum_head_item(
        spec.runner_capabilities.declares_optional_tools,
        json!(direct),
        preflighter.cache.omits_unserved_tools(PROVIDER),
    );
    let manifest = match preflighter
        .persona_tool_manifest(PROVIDER, cwd, "", &item.params, false)
        .await
    {
        Ok(manifest) => manifest,
        Err(error) => {
            preflighter.log_provider_skip(
                PROVIDER,
                STAGE,
                "",
                &format!("{}: {error}", error.code()),
            );
            let observation = if error.code() == "preflight_scope_refused" {
                ProviderObservation::Refused {
                    stage: STAGE,
                    error: error.to_string(),
                }
            } else {
                ProviderObservation::failed(STAGE, &error)
            };
            spec.provider_observations
                .insert(PROVIDER.into(), observation);
            return;
        }
    };
    if let Err(error) = validate_cerebellum_head_catalog(&manifest, entry, &direct) {
        preflighter.log_provider_skip(PROVIDER, STAGE, "", &error);
        spec.provider_observations.insert(
            PROVIDER.into(),
            ProviderObservation::Refused {
                stage: STAGE,
                error,
            },
        );
        return;
    }
    spec.provider_observations
        .insert(PROVIDER.into(), ProviderObservation::Available);
    if manifest.tools.is_empty() {
        return;
    }
    if let Some(fingerprint) = manifest.fingerprint() {
        spec.provider_fingerprints
            .insert(PROVIDER.into(), fingerprint);
    }
    super::tool_definitions::add(
        &mut spec.tool_definitions,
        PROVIDER,
        &manifest.catalog_tools,
    );
    spec.tool_items.push(ToolItem {
        item,
        tools: manifest.tools,
    });
}

fn cerebellum_head_item(optional: bool, direct: Value, omit: bool) -> super::plan::PlanItem {
    let mut params = Map::from_iter([
        (
            "tools".into(),
            json!(["browser_use", "computer_use", "ability_use"]),
        ),
        ("direct".into(), direct),
    ]);
    super::preflight::omit_unserved_tools(&mut params, omit);
    super::plan::PlanItem {
        provider: crate::runner_head_tools::CEREBELLUM_HEAD_PROVIDER.into(),
        preset: None,
        params,
        optional,
    }
}

fn validate_cerebellum_head_catalog(
    manifest: &super::preflight::Manifest,
    provider: &Value,
    direct: &[&str],
) -> Result<(), String> {
    // The host may not implement all requested tools. Never admit an extra
    // name, because the runner will fetch this same selection on its own.
    let mut seen = std::collections::BTreeSet::new();
    for tool in &manifest.tools {
        if !direct.contains(&tool.name.as_str()) || !seen.insert(tool.name.as_str()) {
            return Err(format!(
                "head_catalog_selection_mismatch: requested={direct:?} returned={:?}",
                manifest
                    .tools
                    .iter()
                    .map(|tool| &tool.name)
                    .collect::<Vec<_>>()
            ));
        }
    }
    for tool in &manifest.catalog_tools {
        if !valid_cerebellum_head_descriptor(tool)
            || !super::preflight::catalog_tool_serves_classic(provider, tool)
        {
            return Err(format!("invalid_tool_descriptor: {}", tool["name"]));
        }
    }
    Ok(())
}

fn valid_cerebellum_head_descriptor(tool: &Value) -> bool {
    let schema = &tool["input_schema"];
    schema["type"] == "object"
        && ["allOf", "anyOf", "oneOf"]
            .iter()
            .all(|key| schema.get(key).is_none())
        && cortexkit_role_tool_provider::lint_input_schema(schema).is_empty()
        && tool["schema_digest"]
            .as_str()
            .is_some_and(|digest| !digest.is_empty())
}

/// Add Plexus's exact head fetch after the core tools have claimed their names.
pub async fn add_plexus_head_tools<P: PreflightPort>(
    preflighter: &Preflighter<P>,
    spec: &mut PlanSpec,
    modules: &[Value],
    cwd: &Path,
    admitted: &[String],
) {
    use super::plan::{PlanItem, ToolItem};
    use super::provider::ProviderObservation;
    use crate::runner_head_tools::{
        plexus_head_search_observation, plexus_search_names, valid_plexus_search_descriptor,
        PLEXUS_HEAD_PROVIDER, PLEXUS_HEAD_SEARCH,
    };

    let provider = PLEXUS_HEAD_PROVIDER;
    let preset = SessionKind::Head.role_preset();
    let stage = "head search catalog";
    let mut capabilities = std::collections::BTreeSet::new();
    for (name, capability) in PLEXUS_HEAD_SEARCH {
        let observation = if admitted.iter().any(|entry| entry == name) {
            capabilities.insert(capability);
            ProviderObservation::Available
        } else {
            ProviderObservation::Refused {
                stage,
                error: "search tool not admitted".into(),
            }
        };
        spec.provider_observations
            .insert(plexus_head_search_observation(name), observation);
    }
    if capabilities.is_empty() {
        return;
    }
    let mut item = PlanItem::new(provider, preset, json!({"capabilities": capabilities}));
    item.optional = spec.runner_capabilities.declares_optional_tools;
    let failed = |spec: &mut PlanSpec, error: String, refused: bool| {
        let stage = if refused {
            "head search catalog validation"
        } else {
            stage
        };
        preflighter.log_provider_skip(provider, stage, preset, &error);
        let observation = if refused {
            ProviderObservation::Refused { stage, error }
        } else {
            ProviderObservation::Unavailable { stage, error }
        };
        spec.provider_observations
            .insert(provider.into(), observation);
    };
    if let Some(claim) = super::preflight::missing_tool_provider_claim(modules, provider) {
        preflighter.log_provider_skip(provider, stage, preset, "provider_not_ready");
        spec.provider_observations
            .insert(provider.into(), claim.observation());
        return;
    }
    if modules
        .iter()
        .any(|entry| entry["module_id"] == provider && entry["ready"] == false)
    {
        failed(spec, "provider_not_ready".into(), false);
        return;
    }
    // This fetch is never required during core's preflight, even when the
    // runner does not understand optional items. Do not retry the whole plan.
    let fetch = async |params: &Map<String, Value>, spec: &mut PlanSpec| match preflighter
        .persona_tool_manifest(provider, cwd, preset, params, false)
        .await
    {
        Ok(manifest) => Some(manifest),
        Err(error) => {
            preflighter.log_provider_skip(
                provider,
                stage,
                preset,
                &format!("{}: {error}", error.code()),
            );
            spec.provider_observations
                .insert(provider.into(), ProviderObservation::failed(stage, &error));
            None
        }
    };
    let Some(mut manifest) = fetch(&item.params, spec).await else {
        return;
    };
    let mismatch = |spec: &mut PlanSpec, manifest: &super::preflight::Manifest| {
        failed(
            spec,
            format!(
                "head_catalog_selection_mismatch: admitted={capabilities:?} returned={:?}",
                manifest.tools,
            ),
            true,
        );
    };
    if capabilities.len() < PLEXUS_HEAD_SEARCH.len() {
        // The head preset can return both searches even when capabilities is
        // narrower. Learn the names for the runner's exact fetch from the reply.
        let Some(names) = plexus_search_names(&manifest.tools, &capabilities, false) else {
            mismatch(spec, &manifest);
            return;
        };
        item.params.insert("tools".into(), json!(names));
        preflighter
            .cache
            .omit_unserved_tools(provider, &mut item.params);
        let Some(selected) = fetch(&item.params, spec).await else {
            return;
        };
        manifest = selected;
    }
    let Some(names) = plexus_search_names(&manifest.tools, &capabilities, true) else {
        mismatch(spec, &manifest);
        return;
    };
    if item
        .params
        .get("tools")
        .is_some_and(|tools| *tools != json!(names))
        || spec
            .tool_items
            .iter()
            .flat_map(|item| &item.tools)
            .any(|tool| names.contains(&tool.name.as_str()))
    {
        mismatch(spec, &manifest);
        return;
    }
    let entry = modules
        .iter()
        .find(|module| module["module_id"] == provider)
        .expect("claimed provider");
    for tool in &manifest.catalog_tools {
        if !valid_plexus_search_descriptor(tool)
            || !super::preflight::catalog_tool_serves_classic(entry, tool)
        {
            failed(
                spec,
                format!("invalid_tool_descriptor: {}", tool["name"]),
                true,
            );
            return;
        }
    }
    if let Some(fingerprint) = manifest.fingerprint() {
        spec.provider_fingerprints
            .insert(provider.into(), fingerprint);
    }
    spec.provider_observations
        .insert(provider.into(), ProviderObservation::Available);
    super::tool_definitions::add(
        &mut spec.tool_definitions,
        provider,
        &manifest.catalog_tools,
    );
    spec.tool_items.push(ToolItem {
        item,
        tools: manifest.tools,
    });
}

fn direct_search_items(
    kind: SessionKind,
    providers: &[super::capability::ProviderCatalog],
) -> Vec<super::plan::ToolItem> {
    if kind == SessionKind::Head {
        return Vec::new();
    }
    let tags = if kind == SessionKind::Worker {
        vec![
            super::capability::PUBLIC_CODE_SEARCH,
            super::capability::WEB_SEARCH,
        ]
    } else {
        vec![super::capability::PUBLIC_CODE_SEARCH]
    };
    let mut items = Vec::new();
    for provider in providers {
        let item = capability_tool_item(kind, provider, &tags);
        if !item.tools.is_empty() {
            items.push(item);
        }
    }
    items
}

async fn add_basal_head_tools<P: PreflightPort>(
    preflighter: &Preflighter<P>,
    spec: &mut PlanSpec,
    modules: &[Value],
    cwd: &Path,
) -> Result<(), ComposeError> {
    let basal = crate::flow_relay::BASAL_MODULE_ID;
    let missing = || {
        ComposeError::Preflight(PreflightError::Malformed {
            module: basal.into(),
            message: "Basal owns flow approvals but its tool catalog offers no flow tool in the head preset, so a head would be left without the flow tool".into(),
        })
    };
    // Re-read the head preset: the same provider may still have a cached
    // catalog from before its preset began offering flow.
    let (manifest, preset) = preflighter
        .direct_catalog(basal, cwd, "head", true)
        .await
        .map_err(ComposeError::Preflight)?
        .filter(|(_, preset)| preset.as_deref() == Some("head"))
        .ok_or_else(missing)?;
    // The runner fetches Basal's head preset without a capability filter.
    // Its composition must include the complete classic tool set from that
    // answer, including codemode even if capability discovery omitted it.
    let tools = manifest.for_classic(modules, basal).tools;
    if !tools
        .iter()
        .any(|tool| tool.name == crate::flow_relay::FLOW_TOOL_NAME)
    {
        return Err(missing());
    }
    if let Some(item) = spec
        .tool_items
        .iter_mut()
        .find(|item| item.item.provider == basal)
    {
        if item.item.preset != preset || !item.item.params.is_empty() {
            return Err(missing());
        }
        item.item.optional = false;
        item.tools = tools;
    } else {
        spec.tool_items.push(super::plan::ToolItem {
            item: super::plan::PlanItem::new(basal, "head", json!({})),
            tools,
        });
    }
    if (super::plan::provides_system_text_default(modules, basal)
        || preflighter.requires_system_text_preset(basal))
        && !spec
            .system_text_items
            .iter()
            .any(|item| item.provider == basal)
    {
        spec.system_text_items
            .push(super::plan::PlanItem::new(basal, "head", json!({})));
    }
    spec.provider_observations.insert(
        basal.into(),
        super::provider::ProviderObservation::Available,
    );
    Ok(())
}

fn capability_tool_item(
    kind: SessionKind,
    provider: &super::capability::ProviderCatalog,
    capabilities: &[&str],
) -> super::plan::ToolItem {
    let mut item =
        super::plan::PlanItem::new(&provider.module, kind.role_preset(), json!({})).optional();
    item.preset = provider.preset.clone();
    super::plan::ToolItem {
        item,
        tools: provider.selected(capabilities),
    }
}

/// The core text item of a worker running `role`.
pub fn worker_text(role: &str) -> super::plan::PlanItem {
    worker_role_item(role)
}

#[cfg(any(test, feature = "test-support"))]
#[cfg_attr(not(test), allow(dead_code, unused_imports))]
#[path = "production_tests.rs"]
pub mod tests;

#[cfg(test)]
mod cerebellum_head_tests {
    use super::*;
    use crate::runner_head_tools::{CEREBELLUM_HEAD_PROVIDER, CEREBELLUM_HEAD_TOOLS};

    pub(super) fn ready_cerebellum() -> Value {
        json!({"module_id":CEREBELLUM_HEAD_PROVIDER,"ready":true,"capabilities":{"provides":[
            cortexkit_role_tool_provider::PROVIDES,"call-modes/v1"
        ]}})
    }

    pub(super) fn recording(file: &str) -> (Value, Value) {
        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../test-vectors/cerebellum-tool-catalog-v1")
            .join(file);
        let capture: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        let decode = |frame: &str| {
            let body = capture[frame]["body_utf8"].as_str().unwrap();
            assert_eq!(capture[frame]["body_length"], json!(body.len()));
            serde_json::from_str::<Value>(body).unwrap()
        };
        (decode("request")["arguments"].clone(), decode("reply"))
    }

    #[test]
    fn cerebellum_head_recording_obeys_selection_and_flat_schema() {
        for (file, names) in [
            ("browser-direct.json", &["browser_use"][..]),
            (
                "browser-and-computer-direct.json",
                &["browser_use", "computer_use"][..],
            ),
        ] {
            let (request, reply) = recording(file);
            assert!(request.get("preset").is_none());
            assert_eq!(request["params"]["direct"], json!(names));
            let manifest =
                super::super::preflight::manifest_from_answer("cerebellum", &reply).unwrap();
            assert!(manifest.presets.is_empty());
            assert_eq!(manifest.tools.len(), names.len());
            validate_cerebellum_head_catalog(&manifest, &ready_cerebellum(), names)
                .unwrap_or_else(|error| panic!("{file}: {error}"));
        }

        let (request, reply) = recording("empty-direct.json");
        assert_eq!(request["params"]["direct"], json!([]));
        assert_eq!(reply["tools"], json!([]));
        let (request, digest) = recording("digest-only.json");
        assert_eq!(request["digest_only"], true);
        assert!(super::super::preflight::is_digest_only_answer(&digest));
        let (request, refused) = recording("preset-refused.json");
        assert!(request["preset"].is_string());
        assert_eq!(refused["code"], "invalid_request");
    }

    #[test]
    fn cerebellum_catalog_digest_probe_ignores_additive_members() {
        let is_probe = super::super::preflight::is_digest_only_answer;
        let (_, mut digest) = recording("digest-only.json");
        assert!(is_probe(&digest));
        prefrontal_test_support::add_unknown_members(&mut digest);
        assert!(is_probe(&digest));

        let (_, mut full) = recording("empty-direct.json");
        full["generation"] = digest["generation"].clone();
        full["catalog_digest"] = digest["catalog_digest"].clone();
        prefrontal_test_support::add_unknown_members(&mut full);
        assert!(!is_probe(&full));
        digest["code"] = json!("plan_param_refused");
        assert!(!is_probe(&digest));
    }

    #[tokio::test]
    async fn cerebellum_head_uses_the_same_scoped_selection_as_the_runner() {
        let root = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
        let (both_request, both) = recording("browser-and-computer-direct.json");
        let (browser_request, browser) = recording("browser-direct.json");
        // The recordings have no computer-only case, so simulate that selection.
        let mut computer_only = both.clone();
        computer_only["tools"]
            .as_array_mut()
            .unwrap()
            .retain(|t| t["name"] == "computer_use");
        let mut computer_request = both_request.clone();
        computer_request["params"]["direct"] = json!(["computer_use"]);
        for (epoch, request, reply, optional) in [
            (17, both_request.clone(), both.clone(), true),
            (18, both_request, browser.clone(), false),
            (19, browser_request, browser, true),
            (20, computer_request, computer_only, false),
        ] {
            let expected = request.clone();
            let owner_reply = reply.clone();
            let scope_ref = format!("{epoch:032x}");
            let fake = super::plexus_head_tests::scoped_fake(&scope_ref, epoch, move |request| {
                assert_eq!(*request, expected);
                owner_reply.clone()
            });
            let mut spec = super::plexus_head_tests::core_spec(optional);
            let admitted =
                serde_json::from_value::<Vec<String>>(request["params"]["direct"].clone()).unwrap();
            add_cerebellum_head_tools(
                &fake,
                &mut spec,
                &[ready_cerebellum()],
                root.path(),
                &admitted,
            )
            .await;
            super::super::plan::check_broca_head_forwarding(&spec).unwrap();
            let plan = super::super::plan::build_plan(&spec).unwrap();
            let item = &plan.value["tool_items"][1];
            assert_eq!(item["provider"], CEREBELLUM_HEAD_PROVIDER);
            assert!(item.get("preset").is_none());
            assert_eq!(item["params"], request["params"]);
            assert_eq!(item["optional"].as_bool(), optional.then_some(true));
            for name in CEREBELLUM_HEAD_TOOLS {
                let expected = reply["tools"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|tool| tool["name"] == *name);
                assert_eq!(
                    plan.tool_names
                        .iter()
                        .filter(|tool| tool.as_str() == *name)
                        .count(),
                    usize::from(expected.is_some())
                );
                let expected = expected.cloned().map(|mut tool| {
                    tool["module"] = json!(CEREBELLUM_HEAD_PROVIDER);
                    tool
                });
                assert_eq!(spec.tool_definitions.get(*name), expected.as_ref());
            }
        }
    }

    #[tokio::test]
    async fn cerebellum_head_omits_empty_unavailable_and_invalid_catalogs() {
        use super::super::provider::ProviderObservation;
        let root = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
        let (_, browser) = recording("browser-direct.json");
        let (_, both) = recording("browser-and-computer-direct.json");
        let mut extra = browser.clone();
        extra["tools"]
            .as_array_mut()
            .unwrap()
            .push(json!({"name":"ability_use"}));
        let mut duplicate = browser.clone();
        duplicate["tools"]
            .as_array_mut()
            .unwrap()
            .push(browser["tools"][0].clone());
        let mut nonflat = browser.clone();
        nonflat["tools"][0]["input_schema"]["oneOf"] = json!([]);
        for (case, reply, refused, missing, collision) in [
            ("deselected", both, true, false, false),
            ("unexpected", extra, true, false, false),
            ("duplicate", duplicate, true, false, false),
            ("nonflat", nonflat, true, false, false),
            ("empty", json!({"tools":[]}), false, false, false),
            (
                "plan refusal",
                json!({"code":"plan_param_refused"}),
                true,
                false,
                false,
            ),
            (
                "invalid request",
                json!({"code":"invalid_request"}),
                false,
                false,
                false,
            ),
            ("missing", Value::Null, false, true, false),
            ("collision", Value::Null, true, false, true),
        ] {
            let fake = super::plexus_head_tests::scoped_fake(
                "fedcba9876543210fedcba9876543210",
                17,
                move |request| {
                    assert!(
                        !missing && !collision,
                        "inadmissible owner should not be called"
                    );
                    assert_eq!(request["params"]["direct"], json!(["browser_use"]));
                    reply.clone()
                },
            );
            let mut spec = super::plexus_head_tests::core_spec(true);
            if collision {
                spec.tool_items[0]
                    .tools
                    .push(super::super::plan::ComposedTool {
                        name: "browser_use".into(),
                        capabilities: Vec::new(),
                    });
                spec.tool_definitions
                    .insert("browser_use".into(), json!({"module":CORE_PROVIDER}));
            }
            let original = spec.clone();
            let modules = if missing {
                Vec::new()
            } else {
                vec![ready_cerebellum()]
            };
            add_cerebellum_head_tools(
                &fake,
                &mut spec,
                &modules,
                root.path(),
                &["browser_use".into()],
            )
            .await;
            assert_eq!(spec.tool_items, original.tool_items, "{case}");
            assert_eq!(spec.tool_definitions, original.tool_definitions, "{case}");
            assert_eq!(
                matches!(
                    spec.provider_observations[CEREBELLUM_HEAD_PROVIDER],
                    ProviderObservation::Refused { .. }
                ),
                refused,
                "{case}"
            );
            assert!(fake.required_fetch_error().is_none());
        }
    }
}

#[cfg(test)]
mod plexus_head_tests {
    use super::*;

    const VECTORS: &str = "../../../../test-vectors/plexus-tool-catalog-v1/";

    fn ready_plexus() -> Vec<Value> {
        vec![
            json!({"module_id":"plexus", "ready":true, "capabilities":{"provides":[
                cortexkit_role_tool_provider::PROVIDES, "call-modes/v1"
            ]}}),
        ]
    }

    pub(super) fn core_spec(optional: bool) -> PlanSpec {
        let mut spec = PlanSpec::default();
        spec.runner_capabilities.declares_optional_tools = optional;
        crate::runner_head_tools::use_runner_head_tools(
            &mut spec,
            &[],
            &crate::forwarding_provider::ServedTools::from_catalog_modules(&[]),
            true,
        )
        .unwrap();
        spec
    }

    pub(super) fn scoped_fake(
        scope_ref: &str,
        epoch: u64,
        respond: impl Fn(&Value) -> Value + Send + Sync + 'static,
    ) -> Preflighter<SubcPreflightPort> {
        let scope = crate::flow_relay::HeadScope {
            agent_id: format!("agent-{epoch}"),
            session_id: format!("head-{epoch}"),
            harness: "opencode".into(),
            scope_ref: scope_ref.into(),
            scope_epoch: epoch,
            attributes: subc_protocol::scope::ScopeAttributes::default(),
        };
        let mut port = SubcPreflightPort::new("unused").with_head_scope(scope);
        let scope_ref = scope_ref.to_owned();
        port.test_scoped_call = Some(Box::new(move |identity, selector, name, request| {
            let selector = selector.expect("the provider must receive the head's selector");
            assert_eq!(identity.session, format!("head-{epoch}"));
            assert_eq!(selector.scope_ref, scope_ref);
            assert_eq!(selector.scope_epoch, Some(epoch));
            assert_eq!(name, "tool.catalog");
            respond(request)
        }));
        Preflighter::new(Arc::new(ManifestCache::new()), port, "same-machine")
            .with_required_fetches(true)
    }

    fn vectors(both_searches: bool) -> (Value, Value) {
        let stem = if both_searches {
            "composed-head-third-party"
        } else {
            "composed-head-model-runner"
        };
        let folder = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("src/fetch_plan")
            .join(VECTORS);
        let fixture = |kind| {
            serde_json::from_slice(
                &std::fs::read(folder.join(format!("{stem}.{kind}.json"))).unwrap(),
            )
            .unwrap()
        };
        (fixture("request"), fixture("reply"))
    }

    fn search_replies(name: &str) -> Value {
        match name {
            "web_search" => json!({
                "success": serde_json::from_str::<Value>(include_str!(
                    "../../../../test-vectors/plexus-web-search-tool-result-v1/result.json"
                )).unwrap(),
                "refusal": serde_json::from_str::<Value>(include_str!(
                    "../../../../test-vectors/plexus-web-search-tool-result-v1/refusal-rate-limited.json"
                )).unwrap()
            }),
            "code_search" => json!({
                "success": {"isError":false,"content":[{"type":"text","text":"1 code match"}],
                    "structuredContent":{"matches":[{"repository":"example/search","path":"src/lib.rs","line":1}]}},
                "refusal": {"isError":true,"errorCode":"rate_limited",
                    "content":[{"type":"text","text":"Search quota exhausted."}],
                    "structuredContent":{"code":"rate_limited","retry_after_ms":60000,"diagnostic":"fixture owner detail"}}
            }),
            _ => Value::Null,
        }
    }

    #[tokio::test]
    async fn direct_provider_head_parity_vectors_match_composed_catalogs() {
        use super::cerebellum_head_tests::{ready_cerebellum, recording};
        use crate::runner_head_tools::{
            admitted_cerebellum_head_tools, admitted_plexus_head_search, CEREBELLUM_HEAD_PROVIDER,
            CEREBELLUM_HEAD_TOOLS, PLEXUS_HEAD_PROVIDER, PLEXUS_HEAD_SEARCH,
        };
        use sha2::{Digest, Sha256};

        let root = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
        let mut runners = Map::new();
        for runner in ["third_party_harness", "model_runner"] {
            let (browser_request, browser_reply) = recording("browser-and-computer-direct.json");
            let (search_request, search_reply) = vectors(true);
            let fake = scoped_fake("fedcba9876543210fedcba9876543210", 17, move |request| {
                if *request == browser_request {
                    browser_reply.clone()
                } else {
                    assert_eq!(*request, search_request);
                    search_reply.clone()
                }
            });
            let mut spec = core_spec(true);
            let browser = admitted_cerebellum_head_tools(&[], Ok::<_, ()>(false));
            let search = admitted_plexus_head_search(&[]);
            add_cerebellum_head_tools(
                &fake,
                &mut spec,
                &[ready_cerebellum()],
                root.path(),
                &browser,
            )
            .await;
            add_plexus_head_tools(&fake, &mut spec, &ready_plexus(), root.path(), &search).await;
            if runner == "model_runner" {
                super::super::plan::check_broca_head_forwarding(&spec).unwrap();
            }
            let plan = super::super::plan::build_plan(&spec).unwrap();
            let items: Vec<_> = plan.value["tool_items"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|item| {
                    item["provider"] == CEREBELLUM_HEAD_PROVIDER
                        || item["provider"] == PLEXUS_HEAD_PROVIDER
                })
                .collect();
            let mut tools = Map::new();
            for name in CEREBELLUM_HEAD_TOOLS
                .iter()
                .copied()
                .chain(PLEXUS_HEAD_SEARCH.map(|(name, _)| name))
            {
                let mut descriptor = plan.tool_definitions[name].clone();
                let provider = descriptor
                    .as_object_mut()
                    .unwrap()
                    .remove("module")
                    .unwrap();
                let replies = search_replies(name);
                let entry = if replies.is_null() {
                    json!({"provider":provider,"descriptor":descriptor})
                } else {
                    json!({"provider":provider,"descriptor":descriptor,"replies":replies})
                };
                tools.insert(name.into(), entry);
            }
            runners.insert(runner.into(), json!({"tool_items":items,"tools":tools}));
        }
        let after = format!("{}\n", serde_json::to_string_pretty(&runners).unwrap());
        let pinned = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../test-vectors/direct-provider-tools-parity");
        let output = std::env::var_os("UPDATE_DIRECT_PROVIDER_TOOLS_PARITY").map(PathBuf::from);
        if let Some(output) = &output {
            std::fs::create_dir_all(output).unwrap();
        }
        let before = std::fs::read(pinned.join("before.json")).unwrap();
        let sums = format!(
            "{:x}  after.json\n{:x}  before.json\n",
            Sha256::digest(after.as_bytes()),
            Sha256::digest(before),
        );
        for (file, contents) in [("after.json", after), ("SHA256SUMS", sums)] {
            if let Some(output) = &output {
                std::fs::write(output.join(file), contents).unwrap();
            } else {
                assert_eq!(
                    std::fs::read_to_string(pinned.join(file)).unwrap(),
                    contents,
                    "{file} drift"
                );
            }
        }
    }

    #[tokio::test]
    async fn plexus_head_items_use_scope_and_exact_request_and_preserve_owner_descriptors() {
        let root = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
        let (_, full) = vectors(true);
        for both_searches in [true, false] {
            let (request, reply) = vectors(both_searches);
            let omitted = (!both_searches).then(|| json!("web_search"));
            for (scope_ref, epoch, optional) in [
                ("fedcba9876543210fedcba9876543210", 17, true),
                ("0123456789abcdef0123456789abcdef", 18, false),
            ] {
                let expected_request = request.clone();
                let mut reply = reply.clone();
                // Distinct scoped replies with otherwise identical cache keys.
                reply["generation"] = json!(epoch);
                reply["catalog_digest"] = json!(format!("test-digest-{epoch}"));
                let owner_reply = reply.clone();
                let full = full.clone();
                let fake = scoped_fake(scope_ref, epoch, move |request| {
                    if !both_searches && request["params"].get("tools").is_none() {
                        assert_eq!(
                            request["params"],
                            json!({"capabilities":["code.search.public/v1"]})
                        );
                        return full.clone();
                    }
                    assert_eq!(*request, expected_request);
                    owner_reply.clone()
                });
                let mut spec = core_spec(optional);
                let admitted =
                    crate::runner_head_tools::admitted_plexus_head_search(omitted.as_slice());
                add_plexus_head_tools(&fake, &mut spec, &ready_plexus(), root.path(), &admitted)
                    .await;
                let plan = super::super::plan::build_plan(&spec).unwrap();
                let item = &plan.value["tool_items"][1];
                assert_eq!(item["provider"], "plexus");
                assert_eq!(item["params"], request["params"]);
                assert_eq!(item["optional"].as_bool(), optional.then_some(true));
                assert_eq!(
                    spec.provider_fingerprints["plexus"].generation,
                    Some(json!(epoch))
                );
                for tool in reply["tools"].as_array().unwrap() {
                    let name = tool["name"].as_str().unwrap();
                    let mut definition = tool.clone();
                    definition["module"] = json!("plexus");
                    assert_eq!(spec.tool_definitions[name], definition);
                    assert_eq!(
                        plan.tool_names.iter().filter(|tool| *tool == name).count(),
                        1
                    );
                }
                assert_eq!(
                    spec.tool_definitions.contains_key("web_search"),
                    both_searches
                );
            }
        }
    }

    #[tokio::test]
    async fn plexus_head_omits_overreturns_collisions_and_unavailable_replies() {
        use super::super::provider::ProviderObservation;

        let root = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
        let (_, full) = vectors(true);
        let (_, selected) = vectors(false);
        let mut collision = selected.clone();
        collision["tools"]
            .as_array_mut()
            .unwrap()
            .push(json!({"name":"work"}));
        let mut fifth = selected.clone();
        fifth["tools"]
            .as_array_mut()
            .unwrap()
            .push(json!({"name":"unexpected"}));
        for (reply, refused, missing) in [
            (full.clone(), true, false),
            (collision, true, false),
            (fifth, true, false),
            (json!({"code":"plan_param_refused"}), true, false),
            (json!({"code":"invalid_request"}), false, false),
            (json!({"code":"catalog_failed"}), false, false),
            (Value::Null, false, true),
        ] {
            let discovery = full.clone();
            let fake = scoped_fake("fedcba9876543210fedcba9876543210", 17, move |request| {
                assert!(!missing, "absent provider should not be called");
                if request["params"].get("tools").is_none() {
                    return discovery.clone();
                }
                assert_eq!(
                    request["params"],
                    json!({"capabilities":["code.search.public/v1"], "tools":["code_search"]})
                );
                reply.clone()
            });
            let mut spec = core_spec(false);
            let core = spec.clone();
            let modules = if missing { Vec::new() } else { ready_plexus() };
            add_plexus_head_tools(
                &fake,
                &mut spec,
                &modules,
                root.path(),
                &["code_search".into()],
            )
            .await;
            assert_eq!(spec.tool_items, core.tool_items);
            assert_eq!(spec.tool_definitions, core.tool_definitions);
            assert_eq!(spec.tool_definitions["work"]["module"], CORE_PROVIDER);
            assert_eq!(
                matches!(
                    spec.provider_observations["plexus"],
                    ProviderObservation::Refused { .. }
                ),
                refused
            );
            assert!(fake.required_fetch_error().is_none());
        }
    }

    /// Service Connections answers the head preset with both searches unless
    /// `params.tools` names a selection; it ignores `params.capabilities`.
    #[tokio::test]
    async fn plexus_head_keeps_a_single_admitted_search() {
        use super::super::provider::ProviderObservation;

        let root = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
        let (_, both) = vectors(true);
        for (admitted, served) in [
            ("web_search", "web_search"),
            ("code_search", "code_search"),
            ("code_search", "github_code_search"),
        ] {
            let mut reply = both.clone();
            for tool in reply["tools"].as_array_mut().unwrap() {
                if tool["name"] == admitted {
                    tool["name"] = json!(served);
                }
            }
            let fake = scoped_fake("fedcba9876543210fedcba9876543210", 17, move |request| {
                let mut reply = reply.clone();
                if let Some(names) = request["params"]["tools"].as_array() {
                    reply["tools"]
                        .as_array_mut()
                        .unwrap()
                        .retain(|tool| names.contains(&tool["name"]));
                }
                reply
            });
            let mut spec = core_spec(false);
            add_plexus_head_tools(
                &fake,
                &mut spec,
                &ready_plexus(),
                root.path(),
                &[admitted.into()],
            )
            .await;
            assert!(
                matches!(
                    spec.provider_observations["plexus"],
                    ProviderObservation::Available
                ),
                "{admitted}: {:?}",
                spec.provider_observations["plexus"]
            );
            let item = spec
                .tool_items
                .iter()
                .find(|item| item.item.provider == "plexus")
                .expect("plexus item");
            assert_eq!(item.item.params["tools"], json!([served]));
            assert_eq!(
                item.tools
                    .iter()
                    .map(|tool| tool.name.as_str())
                    .collect::<Vec<_>>(),
                [served]
            );
        }
    }

    #[tokio::test]
    async fn plexus_head_matches_both_searches_by_capability() {
        let root = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
        for (code_name, extra, available) in [
            ("code_search", None, true),
            ("github_code_search", None, true),
            ("github_code_search", Some("other.search/v1"), false),
            ("github_code_search", Some("code.search.public/v1"), false),
        ] {
            let (expected, mut reply) = vectors(true);
            let tools = reply["tools"].as_array_mut().unwrap();
            let code = tools
                .iter_mut()
                .find(|tool| tool["name"] == "code_search")
                .unwrap();
            code["name"] = json!(code_name);
            if let Some(tag) = extra {
                let mut extra = code.clone();
                extra["name"] = json!("another_search");
                extra["capabilities"] = json!([tag]);
                tools.push(extra);
            }
            let fake = scoped_fake("fedcba9876543210fedcba9876543210", 17, move |request| {
                assert_eq!(*request, expected);
                reply.clone()
            });
            let mut spec = core_spec(true);
            let admitted = crate::runner_head_tools::admitted_plexus_head_search(&[]);
            add_plexus_head_tools(&fake, &mut spec, &ready_plexus(), root.path(), &admitted).await;
            let plan = super::super::plan::build_plan(&spec).unwrap();
            let item = crate::runner_head_refresh::tool_refetch::plan_item(&plan.value, "plexus");
            assert_eq!(item.is_some(), available, "{code_name} / {extra:?}");
            assert_eq!(
                plan.tool_names.iter().any(|name| name == code_name),
                available
            );
            assert_eq!(
                plan.tool_names.iter().any(|name| name == "web_search"),
                available
            );
        }
    }
}
