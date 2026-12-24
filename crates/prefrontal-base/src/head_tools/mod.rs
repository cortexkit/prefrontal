//! Provider catalogs and scoped calls used by runner heads and core tools.

mod call_control;
pub use call_control::RelayCallControl;
pub mod late_results;
mod plugin_programs;
mod route_log;
pub mod run_routes;
pub mod transport;

#[cfg(test)]
mod aft_catalog_tp2_tests;
pub use run_routes::RunParentRoutes;
pub use transport::SubcPort;

use crate::{head_directory::HeadDirectory, BoxFuture};
use prefrontal_core_store::{relay_record::RelayContext, AlfonsoCoreStore};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
};
use std::time::Duration;
use subc_protocol::ErrorBody;

/// Fallback for older providers without `reply.max_ms`: consent can take thirty
/// minutes and the operation still needs time to finish.
pub const DEADLINE: Duration = Duration::from_secs(31 * 60);
/// Allow route setup and transport scheduling beyond the provider's reply bound.
const REPLY_MARGIN: Duration = Duration::from_secs(30);
fn reply_wait(tool: &Value) -> Duration {
    tool["reply"]["max_ms"]
        .as_u64()
        .filter(|ms| *ms > 0)
        .and_then(|ms| Duration::from_millis(ms).checked_add(REPLY_MARGIN))
        .filter(|wait| tokio::time::Instant::now().checked_add(*wait).is_some())
        .unwrap_or(DEADLINE)
}

pub enum CallFailure {
    NotSent(String),
    Unknown(String),
}

/// Keeps the connection under an ensured head route alive while held. The
/// route itself is shared with the head's direct calls, so dropping a lease
/// never closes the route; it only stops pinning the connection that carries it.
pub type RouteLease = Box<dyn std::any::Any + Send + Sync>;

pub trait Port: Send + Sync {
    /// Open, or reuse, the head's own route to `module`: the same route, scope
    /// stamp and connection a direct head call to that provider uses. A child
    /// that a provider admits against its parent head's live route (a flow
    /// read through AFT, a codemode run calling Cerebellum) needs this route to
    /// exist even when the head never called the provider itself. This does not
    /// send a tool request.
    fn ensure_head_route<'a>(
        &'a self,
        module: &'a str,
        context: &'a RelayContext,
    ) -> BoxFuture<'a, Result<RouteLease, ErrorBody>>;
    fn modules(&self) -> BoxFuture<'_, Result<Vec<Value>, String>>;
    fn granted_plugin_tags<'a>(
        &'a self,
        _agent: &'a str,
    ) -> BoxFuture<'a, Result<BTreeSet<String>, String>> {
        Box::pin(async { Ok(Default::default()) })
    }
    fn catalog<'a>(
        &'a self,
        module: &'a str,
        root: &'a Path,
        request: Value,
    ) -> BoxFuture<'a, Result<Value, String>>;
    fn describe<'a>(
        &'a self,
        _module: &'a str,
        _root: &'a Path,
    ) -> BoxFuture<'a, Result<Value, String>> {
        Box::pin(async { Ok(json!({})) })
    }
    fn scoped_catalog<'a>(
        &'a self,
        _module: &'a str,
        _root: &'a Path,
        _request: Value,
        _scope: &'a crate::flow_relay::HeadScope,
    ) -> BoxFuture<'a, Result<Value, String>> {
        Box::pin(async { Err("tool.catalog: preflight_scope_unavailable".into()) })
    }
    fn scoped_run_catalog<'a>(
        &'a self,
        module: &'a str,
        root: &'a Path,
        request: Value,
        scope: &'a crate::flow_relay::HeadScope,
    ) -> BoxFuture<'a, Result<Value, ErrorBody>> {
        Box::pin(async move {
            self.scoped_catalog(module, root, request, scope)
                .await
                .map_err(|message| ErrorBody::new("catalog_fetch_failed", &message))
        })
    }
    fn scoped_describe<'a>(
        &'a self,
        _module: &'a str,
        _root: &'a Path,
        _scope: &'a crate::flow_relay::HeadScope,
    ) -> BoxFuture<'a, Result<Value, String>> {
        Box::pin(async { Err("role.describe: preflight_scope_unavailable".into()) })
    }
    fn call<'a>(
        &'a self,
        module: &'a str,
        context: &'a RelayContext,
        frame: Vec<u8>,
        sent: &'a AtomicBool,
    ) -> BoxFuture<'a, Result<Value, CallFailure>>;
    fn call_projected<'a>(
        &'a self,
        module: &'a str,
        context: &'a RelayContext,
        frame: Vec<u8>,
        sent: &'a AtomicBool,
    ) -> BoxFuture<'a, Result<Value, CallFailure>> {
        self.call(module, context, frame, sent)
    }
    fn call_cancellable<'a>(
        &'a self,
        module: &'a str,
        context: &'a RelayContext,
        frame: Vec<u8>,
        sent: &'a AtomicBool,
        projected: bool,
        _control: Arc<RelayCallControl>,
    ) -> BoxFuture<'a, Result<Value, CallFailure>> {
        if projected {
            self.call_projected(module, context, frame, sent)
        } else {
            self.call(module, context, frame, sent)
        }
    }
    fn call_bounded<'a>(
        &'a self,
        module: &'a str,
        context: &'a RelayContext,
        frame: Vec<u8>,
        sent: &'a AtomicBool,
        projected: bool,
        control: Option<Arc<RelayCallControl>>,
        _wait: Duration,
    ) -> BoxFuture<'a, Result<Value, CallFailure>> {
        if let Some(control) = control {
            self.call_cancellable(module, context, frame, sent, projected, control)
        } else if projected {
            self.call_projected(module, context, frame, sent)
        } else {
            self.call(module, context, frame, sent)
        }
    }
}

#[derive(Default)]
pub struct CatalogState {
    /// Every agent's session has a discovery key of its own, but a provider
    /// mostly answers them all alike. Store an answer with
    /// [`CatalogState::keep_answer`], so that equal answers are held once.
    pub providers: BTreeMap<DiscoveryKey, BTreeMap<String, Arc<Value>>>,
    provider_capabilities: BTreeMap<DiscoveryKey, BTreeMap<String, BTreeSet<String>>>,
    empty_catalog_logged: BTreeSet<String>,
    empty_run_catalog_logged: BTreeSet<(String, u64, String, &'static str)>,
    pub snapshots: BTreeMap<String, Snapshot>,
    refreshing: std::collections::BTreeSet<DiscoveryKey>,
    /// When each discovery key's last refresh finished, and the provider spawn
    /// count at that time (see [`BACKGROUND_REFRESH_INTERVAL`]).
    refreshed: BTreeMap<DiscoveryKey, (tokio::time::Instant, u64)>,
    late_providers: std::collections::BTreeSet<String>,
    late_discovery_errors_logged: BTreeSet<String>,
    /// The tool snapshot each head session last called a relayed tool with,
    /// keyed by the head's bound session (`<harness>:<session>`). This is the
    /// head's own tool set; the first call binds its process-local catalog.
    head_snapshots: BTreeMap<String, String>,
}

impl CatalogState {
    fn keep_answer(&mut self, key: &DiscoveryKey, provider: &str, answer: Value) {
        let held = self
            .providers
            .values()
            .filter_map(|answers| answers.get(provider))
            .find(|held| ***held == answer)
            .cloned();
        self.providers.entry(key.clone()).or_default().insert(
            provider.to_owned(),
            held.unwrap_or_else(|| Arc::new(answer)),
        );
    }
}

// Discovery results are cached per project root and, when the caller has one,
// per session scope (ref and epoch). Unscoped discovery must never fill or
// read a scoped session's cache: providers may answer differently by session.
pub type DiscoveryKey = (PathBuf, Option<(String, u64)>);

mod run_catalog_observations;
pub use run_catalog_observations::ObservedRunCatalog;
pub(crate) use run_catalog_observations::RunProviderFailure;
use run_catalog_observations::{
    reply_admission_cause, RunCatalogObservations, RunProviderObservation,
};

/// The least time between two background refreshes of one discovery key. A
/// refresh asks every provider for its description and catalog, and catalog
/// reads run on every relayed flow call and every 15 s for each live codemode
/// run, so starting one per read kept discovery running all the time. A
/// module spawn still lets the next read refresh at once.
const BACKGROUND_REFRESH_INTERVAL: Duration = Duration::from_secs(60);

pub fn discovery_key(root: &Path, scope: Option<&crate::flow_relay::HeadScope>) -> DiscoveryKey {
    (
        root.to_owned(),
        scope.map(|scope| (scope.scope_ref.clone(), scope.scope_epoch)),
    )
}

pub struct Snapshot {
    pub root: PathBuf,
    /// Shared with the snapshots of other project roots that hold the same
    /// tools: agents in different projects are mostly granted alike.
    pub tools: Arc<Vec<Value>>,
    pub carrier_tools: std::sync::OnceLock<Arc<Vec<crate::rich_ui_carrier::SessionTool>>>,
}

pub struct HeadTools {
    store: Arc<AlfonsoCoreStore>,
    port: Arc<dyn Port>,
    pub catalogs: Mutex<CatalogState>,
    /// Per discovery key, held while that key is discovered in place (see
    /// [`Self::discovery_lock`]).
    initial_refresh: Mutex<BTreeMap<DiscoveryKey, Arc<tokio::sync::Mutex<()>>>>,
    /// Single flight for late-results intake. Holds when the last idle drain
    /// ran (see `poll_late_results`).
    late_pull: tokio::sync::Mutex<tokio::time::Instant>,
    in_flight: Arc<Mutex<call_control::InFlight>>,
    /// Running core `sidekick` calls, so a stop of the calling head's turn
    /// can cancel the one it started (see [`Self::serve`]).
    sidekick_inflight: Option<Arc<crate::sidekick::inflight::SidekickInflight>>,
    /// One task per live codemode run, keeping that run's parent head routes
    /// open (see `run_routes`). Aborting a task releases its routes.
    run_parent_routes: Mutex<BTreeMap<String, tokio::task::JoinHandle<()>>>,
    /// Program catalog reads that named tools a provider no longer serves,
    /// already logged, so each refresh doesn't log the same list again.
    omitted_tool_warnings: crate::fetch_plan::preflight::OmittedToolWarnings,
}

pub fn error(code: &str, message: impl Into<String>) -> ErrorBody {
    ErrorBody::new(code, message)
}

fn log_field(value: &str) -> String {
    value
        .chars()
        .flat_map(|character| character.escape_debug())
        .collect()
}

fn snapshot_key(root: &Path, tools: &[Value]) -> String {
    prefrontal_core::rfc8785::canonical_digest(&json!({"root":root,"tools":tools}))
        .expect("decoded catalog canonicalizes")
}

/// Core's own `sidekick` tool, which gets the calling session's directory and
/// is cancelled by a turn stop.
fn is_core_sidekick(module: &str, name: &str) -> bool {
    prefrontal_core::is_self(&module) && name == "sidekick"
}

/// Whether a head's listing marks this tool `result_format: "tool-result/v1"`
/// although its `tool.catalog` entry declares no format.
///
/// A head reaches core's own tools only through this relay, and the route
/// the relay opens always declares the `tool-result/v1` consumer capability
/// (`transport::tool_result_v1_route_options`). Core's `sidekick` replies with a
/// valid `tool-result/v1` envelope (text parts, `structuredContent` for a pending
/// request, an `errorCode` on every error), so the head's plugin can render
/// it as text. The `tool.catalog` entry stays undeclared: Broca's worker
/// routes do not declare `tool-result/v1`, and a declared tool must send them a
/// body that does not decode as `tool-result/v1`, which would change what
/// they receive today.
fn replies_tool_result_v1_to_heads(module: &str, name: &str) -> bool {
    is_core_sidekick(module, name)
}

/// The head session's own directory from `callerSessionDirectory`, checked
/// before anything is sent: an absolute path to an existing directory that is
/// an acceptable project root. Absent means the registration root serves.
fn caller_session_directory(name: &str, params: &Value) -> Result<Option<PathBuf>, ErrorBody> {
    let Some(value) = params
        .get("callerSessionDirectory")
        .filter(|v| !v.is_null())
    else {
        return Ok(None);
    };
    let refuse = |why: &str| {
        error(
            "invalid_caller_session_directory",
            format!("{name}: callerSessionDirectory {value} {why}; nothing was sent"),
        )
    };
    let Some(text) = value.as_str() else {
        return Err(refuse("is not a string"));
    };
    let path = PathBuf::from(text);
    if !path.is_absolute() {
        return Err(refuse("is not an absolute path"));
    }
    if !path.is_dir() {
        return Err(refuse("is not an existing directory"));
    }
    crate::project_root_guard::check_project_root(&path, "head_tools::serve")
        .map_err(|_| refuse("is not an acceptable project directory"))?;
    Ok(Some(path))
}

/// Do not select an arbitrary owner when two providers publish the same name.
pub fn granted_tools(
    catalogs: &BTreeMap<String, impl std::borrow::Borrow<Value>>,
    config: &Value,
) -> Result<Vec<Value>, ErrorBody> {
    let mut tools = BTreeMap::new();
    let grants = crate::persona::tool_gate::head_provider_grants(config);
    let mut owners: BTreeMap<String, std::collections::BTreeSet<String>> = BTreeMap::new();
    for (module, answer) in catalogs {
        let answer: &Value = answer.borrow();
        for tool in answer["tools"].as_array().into_iter().flatten() {
            for tag in tool["capabilities"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .filter(|tag| grants.contains(tag))
            {
                owners.entry(tag.into()).or_default().insert(module.clone());
            }
        }
    }
    let ambiguous: std::collections::BTreeSet<String> = owners
        .into_iter()
        .filter_map(|(tag, providers)| {
            if providers.len() < 2 {
                return None;
            }
            eprintln!(
                "[head-tools] ambiguous granted tag {tag}: providers {}; projecting neither",
                providers.into_iter().collect::<Vec<_>>().join(", ")
            );
            Some(tag)
        })
        .collect();
    for (module, answer) in catalogs {
        let answer: &Value = answer.borrow();
        for tool in answer["tools"].as_array().into_iter().flatten() {
            if tool["capabilities"].as_array().is_some_and(|tags| {
                tags.iter()
                    .filter_map(Value::as_str)
                    .any(|tag| ambiguous.contains(tag))
            }) {
                continue;
            }
            let granted = tool["capabilities"].as_array().is_some_and(|tags| {
                tags.iter()
                    .any(|tag| tag.as_str().is_some_and(|tag| grants.contains(&tag)))
            });
            if !granted {
                continue;
            }
            let Some(name) = tool["name"].as_str().filter(|n| !n.is_empty()) else {
                return Err(error(
                    "invalid_provider_catalog",
                    "granted tool has no name",
                ));
            };
            if !tool["description"].is_string() || !tool["input_schema"].is_object() {
                return Err(error(
                    "invalid_provider_catalog",
                    format!("{name}: invalid description or schema"),
                ));
            }
            let mut projected = json!({"module_id":module, "name":name, "description":tool["description"], "schema":tool["input_schema"], "capabilities":tool["capabilities"]});
            if let Some(reply) = tool.get("reply") {
                projected["reply"] = reply.clone();
            }
            // Core's own preset-less catalog marks sidekick and review with the
            // codemode-only tool-result/v1 patch for Basal program calls. That mark
            // must not leak onto head listings: heads keep the descriptors they
            // registered, and only core's sidekick replies tool-result/v1 to heads
            // (see `replies_tool_result_v1_to_heads`). Other providers declare the
            // format for the routes heads actually use, so their mark is kept.
            let core_owned = prefrontal_core::is_self(&module);
            if !core_owned {
                if let Some(format) = tool.get("result_format") {
                    projected["result_format"] = format.clone();
                }
            }
            if projected.get("result_format").is_none()
                && replies_tool_result_v1_to_heads(module, name)
            {
                projected["result_format"] =
                    json!(cortexkit_role_tool_provider::TOOL_RESULT_V1_CAPABILITY);
            }
            if tools.insert(name.to_owned(), projected).is_some() {
                return Err(error(
                    "provider_tool_ambiguous",
                    format!("{name}: more than one provider owns this tool"),
                ));
            }
        }
    }
    Ok(tools.into_values().collect())
}

impl HeadTools {
    fn caller_preflight_scope(
        &self,
        incoming: Option<&subc_protocol::scope::ScopeStamp>,
        params: &Value,
    ) -> Result<crate::flow_relay::HeadScope, ErrorBody> {
        let stamped_session = incoming
            .and_then(|stamp| {
                self.store
                    .session_scope_for_ref(&stamp.scope_ref)
                    .ok()
                    .flatten()
            })
            .and_then(|row| row.bound_session)
            .and_then(|bound| bound.split_once(':').map(|(_, session)| session.to_owned()));
        let session = params["callerSession"]
            .as_str()
            .or(stamped_session.as_deref())
            .unwrap_or_default();
        let scope =
            crate::flow_relay::FlowScopeDirectory::resolve_head_scope(self.store.as_ref(), session)
                .map_err(|error| {
                    self::error(
                        "provider_preflight_scope_unavailable",
                        format!("provider discovery: {error:?}"),
                    )
                })?;
        if incoming.is_some_and(|stamp| {
            stamp.scope_ref != scope.scope_ref || stamp.scope_epoch != scope.scope_epoch
        }) {
            return Err(error(
                "provider_preflight_scope_unavailable",
                "provider discovery: incoming scope does not match the calling session",
            ));
        }
        Ok(scope)
    }

    pub fn context_preflight_scope(
        &self,
        context: &RelayContext,
    ) -> Result<crate::flow_relay::HeadScope, ErrorBody> {
        let unavailable = || {
            error(
                "provider_preflight_scope_unavailable",
                "provider discovery: parent scope is no longer live",
            )
        };
        let reference = context
            .scope
            .as_ref()
            .and_then(|scope| scope["ref"].as_str())
            .ok_or_else(unavailable)?;
        let epoch = context
            .scope
            .as_ref()
            .and_then(|scope| scope["scope_epoch"].as_u64())
            .ok_or_else(unavailable)?;
        let row = self
            .store
            .session_scope_for_ref(reference)
            .map_err(|_| unavailable())?
            .ok_or_else(unavailable)?;
        let bound = format!("{}:{}", context.harness, context.session);
        if row.removed_at.is_some()
            || row.scope_epoch != epoch
            || row.bound_session.as_deref() != Some(bound.as_str())
        {
            return Err(unavailable());
        }
        Ok(crate::flow_relay::HeadScope {
            agent_id: String::new(),
            session_id: context.session.clone(),
            harness: context.harness.clone(),
            scope_ref: row.scope_ref.clone(),
            scope_epoch: row.scope_epoch,
            attributes: crate::scope_owner::scope_record(&row, prefrontal_core::MODULE_ID)
                .attributes,
        })
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn enable_codemode_for_test(&self, snapshot: &str) {
        let mut state = self.catalogs.lock().unwrap();
        let snapshot = state.snapshots.get_mut(snapshot).unwrap();
        let mut tool = snapshot.tools[0].clone();
        tool["name"] = json!("codemode");
        Arc::make_mut(&mut snapshot.tools).push(tool);
    }

    pub fn stop_codemode_runs(&self, session: &str) -> Result<(), ErrorBody> {
        let records = self
            .store
            .claim_running_codemode_relays(session, crate::relay_custody::now_ms())
            .map_err(|e| error("relay_record_unavailable", e.to_string()))?;
        for record in records {
            let store = self.store.clone();
            let port = self.port.clone();
            tokio::spawn(async move {
                match tokio::time::timeout(
                    Duration::from_secs(5),
                    Self::withdraw_on(port.as_ref(), &record),
                )
                .await
                {
                    Ok(Ok(answer)) => {
                        if let Err(error) = store.record_relay_withdrawal(&record.id, &answer) {
                            eprintln!("[head-tools] record codemode withdrawal: {error}");
                        }
                    }
                    // The scope-owner sweep retries the durable stop after its lease expires.
                    result => eprintln!("[head-tools] codemode withdrawal deferred: {result:?}"),
                }
            });
        }
        Ok(())
    }

    pub async fn run_catalog(
        self: &Arc<Self>,
        root: &Path,
        scope: &crate::flow_relay::HeadScope,
    ) -> Result<Vec<Value>, String> {
        self.run_catalog_inner(root, scope, None, None, None)
            .await
            .map(|(modules, _)| modules)
    }

    pub async fn worker_run_catalog(
        self: &Arc<Self>,
        root: &Path,
        scope: &crate::flow_relay::HeadScope,
        plan: &Value,
    ) -> Result<Vec<Value>, String> {
        self.run_catalog_inner(root, scope, None, Some(plan), None)
            .await
            .map(|(modules, _)| modules)
    }

    pub async fn configured_run_catalog(
        self: &Arc<Self>,
        root: &Path,
        scope: &crate::flow_relay::HeadScope,
        selection: &crate::fetch_plan::head_selection::HeadSelection,
    ) -> Result<Vec<Value>, String> {
        self.run_catalog_inner(root, scope, Some(selection), None, None)
            .await
            .map(|(modules, _)| modules)
    }

    pub async fn observed_run_catalog(
        self: &Arc<Self>,
        root: &Path,
        scope: &crate::flow_relay::HeadScope,
        selection: Option<&crate::fetch_plan::head_selection::HeadSelection>,
    ) -> Result<ObservedRunCatalog, String> {
        self.observe_run_catalog(root, scope, selection, None).await
    }

    pub async fn observed_worker_run_catalog(
        self: &Arc<Self>,
        root: &Path,
        scope: &crate::flow_relay::HeadScope,
        plan: &Value,
    ) -> Result<ObservedRunCatalog, String> {
        self.observe_run_catalog(root, scope, None, Some(plan))
            .await
    }

    async fn observe_run_catalog(
        self: &Arc<Self>,
        root: &Path,
        scope: &crate::flow_relay::HeadScope,
        selection: Option<&crate::fetch_plan::head_selection::HeadSelection>,
        worker_plan: Option<&Value>,
    ) -> Result<ObservedRunCatalog, String> {
        let mut observations = RunCatalogObservations::default();
        let (modules, live_plugin_tools) = self
            .run_catalog_inner(root, scope, selection, worker_plan, Some(&mut observations))
            .await?;
        Ok(ObservedRunCatalog::with_observations(
            modules,
            live_plugin_tools,
            observations,
            Arc::clone(self),
        ))
    }

    async fn run_catalog_inner(
        &self,
        root: &Path,
        scope: &crate::flow_relay::HeadScope,
        selection: Option<&crate::fetch_plan::head_selection::HeadSelection>,
        worker_plan: Option<&Value>,
        observations: Option<&mut RunCatalogObservations>,
    ) -> Result<(Vec<Value>, BTreeSet<String>), String> {
        use crate::fetch_plan::{
            head_selection::{
                runner_plexus_search_capabilities, runner_provider_tools, CatalogPreset,
            },
            plan::has_runner_head_core_item,
        };
        use crate::runner_head_tools::{
            is_cerebellum_head_tool, is_plexus_head_search, is_plexus_head_search_capability,
            plexus_search_names, CEREBELLUM_HEAD_PROVIDER, PLEXUS_HEAD_PROVIDER,
            PLEXUS_HEAD_SEARCH,
        };

        let head_plan = if worker_plan.is_some() || scope.agent_id.is_empty() {
            None
        } else {
            crate::codemode_scope::head_run_plan(
                &self.store,
                &scope.agent_id,
                &scope.harness,
                &scope.session_id,
            )
            .map_err(|error| error.message)?
        };
        let compaction_provider = head_plan.as_ref().and_then(|plan| {
            plan["composition"]["compaction"]["provider"]
                .as_str()
                .or_else(|| plan["compaction_item"]["provider"].as_str())
        });
        let runner_plan = head_plan
            .as_ref()
            .filter(|plan| has_runner_head_core_item(plan));
        let observed_head = observations.is_some() && worker_plan.is_none();
        let (mut observations, mut failures) = match observations {
            Some(observed) => (Some(&mut observed.providers), Some(&mut observed.failures)),
            None => (None, None),
        };
        let mut record = |provider: &str, preset: Option<&str>, count, refusal, cause| {
            if let Some(observations) = observations.as_mut() {
                observations.push(RunProviderObservation::new(
                    provider, preset, count, refusal, cause,
                ));
            }
        };
        let mut modules = self.port.modules().await?;
        let mut live_plugin_tools = BTreeSet::new();
        let mut plexus_grants = None;
        for module in &mut modules {
            let declares_runs = module["capabilities"]["provides"]
                .as_array()
                .is_some_and(|caps| {
                    caps.iter()
                        .any(|cap| cap == "call-modes/v1" || cap == "agent-run-scopes/v1")
                });
            if !declares_runs {
                if let Some(id) = module["module_id"].as_str().filter(|id| {
                    observed_head
                        && crate::fetch_plan::preflight::catalog_claims_tool_provider(
                            std::slice::from_ref(module),
                            id,
                        )
                }) {
                    record(id, None, None, None, "no_run_capability");
                }
                continue;
            }
            let id = module["module_id"]
                .as_str()
                .ok_or("run provider has no module id")?;
            let state = module["state"].as_str();
            if let Some(plan) = runner_plan
                .filter(|_| matches!(id, PLEXUS_HEAD_PROVIDER | CEREBELLUM_HEAD_PROVIDER))
            {
                if !crate::fetch_plan::preflight::catalog_claims_tool_provider(
                    std::slice::from_ref(module),
                    id,
                ) {
                    record(id, None, None, None, "no_direct_catalog_request");
                    module["roles"] = json!([{"role":"tool_provider", "tools":[]}]);
                    continue;
                }
                let direct_item = || {
                    plan["tool_items"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .find(|item| {
                            item["provider"] == id
                                && if id == PLEXUS_HEAD_PROVIDER {
                                    item["preset"] == "head"
                                } else {
                                    item.get("preset").is_none()
                                }
                        })
                        .map(CatalogPreset::from_wire_item)
                };
                let request = selection
                    .and_then(|selection| selection.runner_provider_request(id))
                    .cloned()
                    .or_else(direct_item);
                let expected = runner_provider_tools(plan, selection, id);
                let granted = if id == PLEXUS_HEAD_PROVIDER {
                    if plexus_grants.is_none() {
                        plexus_grants = Some(
                            match self.port.granted_plugin_tags(&scope.agent_id).await {
                                Ok(tags) => tags,
                                Err(error) => {
                                    tracing::warn!(agent = %scope.agent_id, provider = id, %error,
                                    "program catalog left out plugin tools because plugin access could not be read");
                                    BTreeSet::new()
                                }
                            },
                        );
                    }
                    plexus_grants.as_ref()
                } else {
                    None
                };
                let request = request.or_else(|| {
                    granted
                        .filter(|tags| !tags.is_empty())
                        .map(|_| CatalogPreset {
                            preset: Some("head".into()),
                            params: Default::default(),
                        })
                });
                let mut tools = Vec::new();
                if let Some(mut request) = request {
                    let preset = request.preset.clone();
                    let preset = preset.as_deref();
                    let search = runner_plexus_search_capabilities(plan, selection);
                    let parse = |answer| {
                        crate::fetch_plan::preflight::manifest_from_answer_for_preset(
                            id, &answer, preset,
                        )
                        .map_err(|error| ErrorBody::new(error.code(), &error.to_string()))
                    };
                    let reply = async {
                        if let Some(tags) = granted {
                            // Never replay names from an applied plan: the provider
                            // can rename a search without changing its capability.
                            // The plan's `tools_missing` choice still applies to
                            // the names chosen below.
                            let omit = request
                                .params
                                .contains_key(crate::fetch_plan::preflight::TOOLS_MISSING_PARAM);
                            crate::fetch_plan::preflight::remove_tools_param(&mut request.params);
                            request.params.remove("direct");
                            request.params.insert("capabilities".into(), json!(search));
                            if search.len() < PLEXUS_HEAD_SEARCH.len() || !tags.is_empty() {
                                let mut selectors = Vec::new();
                                if !search.is_empty() {
                                    let discovery = self
                                        .full_run_catalog(
                                            id,
                                            root,
                                            request.request(),
                                            scope,
                                            state,
                                            &mut failures,
                                        )
                                        .await?;
                                    let manifest = parse(discovery)?;
                                    let names =
                                        plexus_search_names(&manifest.tools, &search, false)
                                            .ok_or_else(|| {
                                                ErrorBody::new(
                                                    "head_catalog_selection_mismatch",
                                                    "search capability discovery mismatch",
                                                )
                                            })?;
                                    selectors.extend(names.into_iter().map(str::to_owned));
                                }
                                selectors.extend(tags.iter().cloned());
                                request.params.insert("tools".into(), json!(selectors));
                                crate::fetch_plan::preflight::omit_unserved_tools(
                                    &mut request.params,
                                    omit,
                                );
                            }
                        }
                        self.full_run_catalog(
                            id,
                            root,
                            request.request(),
                            scope,
                            state,
                            &mut failures,
                        )
                        .await
                    }
                    .await;
                    let count = reply
                        .as_ref()
                        .ok()
                        .and_then(|answer| answer["tools"].as_array().map(Vec::len));
                    let manifest = reply.and_then(parse);
                    match manifest {
                        Ok(manifest) => {
                            let actual: BTreeSet<_> = manifest
                                .tools
                                .iter()
                                .map(|tool| tool.name.as_str())
                                .collect();
                            let mut plugins = BTreeSet::new();
                            let admitted = if let Some(grants) = granted {
                                let (extensions, searches): (Vec<_>, Vec<_>) =
                                    manifest.tools.iter().partition(|tool| {
                                        tool.capabilities
                                            .iter()
                                            .any(|tag| plugin_programs::is_plugin_tag(tag))
                                    });
                                plexus_search_names(searches, &search, true).is_some()
                                    && extensions.into_iter().all(|tool| {
                                        !tool
                                            .capabilities
                                            .iter()
                                            .any(|tag| is_plexus_head_search_capability(tag))
                                            && plugin_programs::granted_extra(
                                                &tool.capabilities,
                                                grants,
                                            )
                                            && plugins.insert(tool.name.clone())
                                    })
                            } else {
                                // A name the provider reported as omitted is one
                                // it no longer serves, not a selection mismatch.
                                expected
                                    .iter()
                                    .filter(|name| {
                                        !manifest.omitted.iter().any(|gone| gone == *name)
                                    })
                                    .eq(actual.iter())
                            };
                            if admitted && actual.len() == manifest.tools.len() {
                                record(id, preset, count, None, reply_admission_cause(count));
                                live_plugin_tools.extend(plugins);
                                tools = manifest.catalog_tools;
                            } else {
                                record(id, preset, count, None, "direct_selection_mismatch");
                                tracing::warn!(
                                    provider = id,
                                    ?expected,
                                    ?search,
                                    ?actual,
                                    "codemode_head_catalog_selection_mismatch"
                                );
                            }
                        }
                        Err(error) => {
                            tracing::warn!(provider = id, code = %error.code, error = %error.message, "codemode_head_catalog_unavailable");
                            record(id, preset, count, Some(error.code), "catalog_refused");
                        }
                    }
                } else {
                    record(id, None, None, None, "no_direct_catalog_request");
                }
                module["roles"] = json!([{"role":"tool_provider", "tools":tools}]);
                continue;
            }
            if !crate::fetch_plan::preflight::catalog_claims_tool_provider(
                std::slice::from_ref(module),
                id,
            ) {
                record(id, None, None, None, "no_tool_provider_claim");
                continue;
            }
            // Core's chat preset omits tools that it serves only to programs.
            let planned = worker_plan
                .or_else(|| {
                    head_plan
                        .as_ref()
                        .filter(|_| !matches!(id, PLEXUS_HEAD_PROVIDER | CEREBELLUM_HEAD_PROVIDER))
                })
                .filter(|_| !prefrontal_core::is_self(id))
                .and_then(|plan| plan["tool_items"].as_array())
                .and_then(|items| items.iter().find(|item| item["provider"] == id))
                .map(CatalogPreset::from_plan_item);
            let request = if let Some(selection) = selection.filter(|selection| {
                (!selection.runner_providers_only || selection.providers.contains_key(id))
                    && !prefrontal_core::is_self(id)
            }) {
                let Some(provider) = selection.providers.get(id) else {
                    record(id, None, None, None, "provider_not_selected");
                    continue;
                };
                Some(provider)
            } else {
                planned.as_ref()
            };
            let preset = request.and_then(|request| request.preset.as_deref());
            let mut request = request.map_or_else(|| json!({}), CatalogPreset::request);
            if compaction_provider == Some(id) {
                request["params"]["compacting"] = json!(true);
            }
            // Modes belong to the live tool catalog, not the manifest's tools.
            // A failed read contributes no tools. The open handler decides
            // whether the failure can be left out of the run.
            let answer = match self
                .full_run_catalog(id, root, request, scope, state, &mut failures)
                .await
            {
                Ok(answer) => answer,
                Err(error) => {
                    if observed_head {
                        self.warn_empty_run_catalog(
                            scope,
                            &RunProviderObservation::new(
                                id,
                                preset,
                                None,
                                Some(error.code.clone()),
                                "catalog_refused",
                            ),
                        );
                    }
                    tracing::warn!(
                        provider = id,
                        code = %error.code,
                        error = %error.message,
                        "program catalog left out a provider that didn't answer"
                    );
                    module["roles"] = json!([{"role":"tool_provider", "tools":[]}]);
                    continue;
                }
            };
            crate::fetch_plan::preflight::presets_from_answer(id, &answer, preset)
                .map_err(|error| error.to_string())?;
            let mut tools = Value::Array(
                answer["tools"]
                    .as_array()
                    .ok_or_else(|| format!("{id}: catalog has no tools array"))?
                    .clone(),
            );
            if id == PLEXUS_HEAD_PROVIDER {
                tools
                    .as_array_mut()
                    .expect("run tools")
                    .retain(|tool| !plugin_programs::carries_plugin_tag(tool));
            }
            let count = answer["tools"].as_array().map(Vec::len);
            record(id, preset, count, None, reply_admission_cause(count));
            if module["capabilities"]["provides"]
                .as_array()
                .is_some_and(|caps| {
                    caps.iter()
                        .any(|cap| cap == crate::codemode_head::CAPABILITY)
                })
            {
                // The provider's own catalog lists its program-only tools as
                // codemode-only. The run catalog also tags shared classic
                // tools as head program tools, so the parent scope filters
                // all of them out for runs whose parent is not a head.
                crate::codemode_head::declare_modes(&mut tools);
                crate::codemode_head::declare_run_modes(&mut tools);
                if scope.agent_id.is_empty() {
                    // Remove head-only names before collision detection, so a
                    // new head relay cannot shadow a worker's provider tool.
                    tools.as_array_mut().expect("run tools").retain(|tool| {
                        !tool["capabilities"].as_array().is_some_and(|caps| {
                            caps.iter()
                                .filter_map(Value::as_str)
                                .any(crate::codemode_head::is_program_tool_tag)
                        })
                    });
                }
            }
            module["roles"] = json!([{"role":"tool_provider", "tools":tools}]);
        }
        if !scope.agent_id.is_empty() {
            for module in &mut modules {
                let is_core = module["module_id"]
                    .as_str()
                    .is_some_and(|id| prefrontal_core::is_self(&id));
                let managed = runner_plan.is_some();
                let id = module["module_id"].as_str();
                if (managed && matches!(id, Some(PLEXUS_HEAD_PROVIDER | CEREBELLUM_HEAD_PROVIDER)))
                    || (!managed && is_core)
                {
                    continue;
                }
                for role in module["roles"].as_array_mut().into_iter().flatten() {
                    if let Some(tools) = role["tools"].as_array_mut() {
                        tools.retain(|tool| {
                            if managed {
                                !tool["name"].as_str().is_some_and(|name| {
                                    is_plexus_head_search(name) || is_cerebellum_head_tool(name)
                                })
                            } else {
                                // Heads without runner plans still use the legacy relay.
                                tool["name"] != crate::web_search_relay::WEB_SEARCH_TOOL_NAME
                            }
                        });
                    }
                }
            }
        }
        Ok((modules, live_plugin_tools))
    }

    async fn full_run_catalog(
        &self,
        id: &str,
        root: &Path,
        request: Value,
        scope: &crate::flow_relay::HeadScope,
        state: Option<&str>,
        failures: &mut Option<&mut Vec<RunProviderFailure>>,
    ) -> Result<Value, ErrorBody> {
        let reply = async {
            if let Some(state @ ("starting" | "restarting")) = state.filter(|_| failures.is_some())
            {
                return Err(ErrorBody::new("module_warming", state));
            }
            let catalog = |request| self.port.scoped_run_catalog(id, root, request, scope);
            let answer = catalog(request.clone()).await?;
            if crate::fetch_plan::preflight::is_digest_only_answer(&answer) {
                catalog(request).await
            } else {
                Ok(answer)
            }
        }
        .await;
        if let Ok(answer) = &reply {
            self.omitted_tool_warnings.warn(
                &scope.agent_id,
                id,
                &crate::fetch_plan::preflight::omitted_tool_names(answer),
            );
        }
        if let (Some(failures), Err(error)) = (failures, &reply) {
            failures.push(RunProviderFailure::new(id, error));
        }
        reply
    }

    async fn full_catalog(
        &self,
        id: &str,
        root: &Path,
        request: Value,
        scope: Option<&crate::flow_relay::HeadScope>,
    ) -> Result<Value, String> {
        let catalog = |request| async move {
            match scope {
                Some(scope) => self.port.scoped_catalog(id, root, request, scope).await,
                None => self.port.catalog(id, root, request).await,
            }
        };
        let answer = catalog(request.clone()).await?;
        if crate::fetch_plan::preflight::is_digest_only_answer(&answer) {
            // Missing metadata on a digest probe is not an empty preset list.
            catalog(request).await
        } else {
            Ok(answer)
        }
    }

    async fn head_catalog(
        &self,
        id: &str,
        root: &Path,
        description: Option<&Value>,
        scope: Option<&crate::flow_relay::HeadScope>,
    ) -> Result<Value, String> {
        use crate::fetch_plan::preflight::presets_from_answer;

        let default = self
            .full_catalog(id, root, json!({"params":{}}), scope)
            .await?;
        let listed = presets_from_answer(id, &default, None).map_err(|error| error.to_string())?;
        // Basal lists presets for direct consumers, but only its unnamed
        // catalog includes `flow`, the tool heads use to manage flows.
        // Plexus is the exception: it serves no tools to an unnamed request.
        if id != crate::web_search_relay::PLEXUS_MODULE_ID
            || !default["tools"].as_array().is_some_and(Vec::is_empty)
        {
            return Ok(default);
        }
        let described = description
            .map(|raw| presets_from_answer(id, raw, None))
            .transpose()
            .map_err(|error| error.to_string())?
            .unwrap_or_default();
        if !listed
            .iter()
            .chain(&described)
            .any(|preset| preset == "head")
        {
            return Ok(default);
        }
        let answer = self
            .full_catalog(id, root, json!({"preset":"head","params":{}}), scope)
            .await?;
        presets_from_answer(id, &answer, Some("head")).map_err(|error| error.to_string())?;
        Ok(answer)
    }

    pub fn new(store: Arc<AlfonsoCoreStore>, connection_file: PathBuf) -> Self {
        Self::with_port(store, Arc::new(transport::SubcPort::new(connection_file)))
    }
    pub fn with_port(store: Arc<AlfonsoCoreStore>, port: Arc<dyn Port>) -> Self {
        Self {
            store,
            port,
            catalogs: Mutex::new(CatalogState::default()),
            initial_refresh: Mutex::new(BTreeMap::new()),
            late_pull: tokio::sync::Mutex::new(tokio::time::Instant::now()),
            in_flight: Arc::default(),
            sidekick_inflight: None,
            run_parent_routes: Mutex::new(BTreeMap::new()),
            omitted_tool_warnings: Default::default(),
        }
    }

    pub fn with_sidekick_inflight(
        mut self,
        inflight: Arc<crate::sidekick::inflight::SidekickInflight>,
    ) -> Self {
        self.sidekick_inflight = Some(inflight);
        self
    }

    /// The tools of the snapshot the head bound as `bound_session`
    /// (`<harness>:<session>`) last called a relayed tool with, each as core
    /// projects it (`module_id`, `name`, `capabilities`). Empty for a head that
    /// has not called one yet, so such a head lists no rich-UI carrier.
    #[cfg(any(test, feature = "test-support"))]
    pub fn head_session_tools(&self, bound_session: &str) -> Vec<Value> {
        let state = self.catalogs.lock().unwrap();
        state
            .head_snapshots
            .get(bound_session)
            .and_then(|key| state.snapshots.get(key))
            .map(|snapshot| snapshot.tools.to_vec())
            .unwrap_or_default()
    }

    pub fn head_session_carrier_tools(
        &self,
        bound_session: &str,
    ) -> Arc<Vec<crate::rich_ui_carrier::SessionTool>> {
        let state = self.catalogs.lock().unwrap();
        state
            .head_snapshots
            .get(bound_session)
            .and_then(|key| state.snapshots.get(key))
            .map(|snapshot| {
                Arc::clone(snapshot.carrier_tools.get_or_init(|| {
                    Arc::new(crate::rich_ui_carrier::catalog_tools(&snapshot.tools))
                }))
            })
            .unwrap_or_default()
    }

    /// Record that the head bound as `bound_session` calls with snapshot
    /// `key`. A change pokes the scope sync, which re-derives the head's
    /// rich-UI carrier from the new tool set.
    fn bind_head_snapshot(&self, bound_session: String, key: &str) {
        let previous = self
            .catalogs
            .lock()
            .unwrap()
            .head_snapshots
            .insert(bound_session, key.to_owned());
        if previous.as_deref() != Some(key) {
            crate::scope_owner::scope_set_changed();
        }
    }

    /// Forget the snapshot bindings of heads no longer live.
    pub fn retain_head_snapshots(&self, live: &std::collections::HashSet<&str>) {
        self.catalogs
            .lock()
            .unwrap()
            .head_snapshots
            .retain(|bound_session, _| live.contains(bound_session.as_str()));
    }

    /// Forget scoped discovery for scopes no longer live. `live` maps each live
    /// session scope's ref to its epoch. A scope's previous epoch is kept as
    /// well: while a new head epoch waits for the daemon to accept it, `live`
    /// already names the new epoch but calls still resolve the old one.
    /// Unscoped discovery is per project root and is kept.
    pub fn retain_live_discovery(&self, live: &std::collections::HashMap<&str, u64>) {
        let keep = |key: &DiscoveryKey| match &key.1 {
            None => true,
            Some((scope_ref, epoch)) => live
                .get(scope_ref.as_str())
                .is_some_and(|live| epoch.saturating_add(1) >= *live),
        };
        let mut state = self.catalogs.lock().unwrap();
        state.providers.retain(|key, _| keep(key));
        state.provider_capabilities.retain(|key, _| keep(key));
        state.refreshed.retain(|key, _| keep(key));
        state
            .empty_run_catalog_logged
            .retain(|(scope_ref, epoch, _, _)| {
                live.get(scope_ref.as_str())
                    .is_some_and(|live| epoch.saturating_add(1) >= *live)
            });
    }

    /// The lock a discovery key's in-place discovery holds, so concurrent cold
    /// reads of one key don't each discover, and keys never wait on each
    /// other's providers.
    async fn discovery_lock(&self, key: &DiscoveryKey) -> tokio::sync::OwnedMutexGuard<()> {
        let lock = {
            let mut locks = self.initial_refresh.lock().unwrap();
            // An entry nobody holds or waits on carries no state.
            locks.retain(|_, lock| Arc::strong_count(lock) > 1);
            Arc::clone(locks.entry(key.clone()).or_default())
        };
        lock.lock_owned().await
    }

    pub fn owns(&self, module: &str, name: &str) -> bool {
        self.catalogs
            .lock()
            .unwrap()
            .snapshots
            .values()
            .any(|snapshot| {
                snapshot
                    .tools
                    .iter()
                    .any(|tool| tool["module_id"] == module && tool["name"] == name)
            })
    }

    pub async fn withdraw(
        &self,
        record: &prefrontal_core_store::relay_record::RelayRecord,
    ) -> Result<Value, ErrorBody> {
        Self::withdraw_on(self.port.as_ref(), record).await
    }

    async fn withdraw_on(
        port: &dyn Port,
        record: &prefrontal_core_store::relay_record::RelayRecord,
    ) -> Result<Value, ErrorBody> {
        let sent = AtomicBool::new(false);
        let answer = port
            .call(
                &record.provider,
                &record.context,
                crate::relay_custody::withdraw_frame(record),
                &sent,
            )
            .await
            .map_err(|e| match e {
                CallFailure::NotSent(message) | CallFailure::Unknown(message) => {
                    error("module_timeout", message)
                }
            })?;
        if answer["outcome"] == "provider_error" {
            return Err(serde_json::from_value(answer["error"].clone())
                .unwrap_or_else(|_| error("invalid_response", answer.to_string())));
        }
        serde_json::from_str(answer["replyJson"].as_str().unwrap_or(""))
            .map_err(|e| error("invalid_response", e.to_string()))
    }

    /// Called at registration, never in a per-turn hook. A failed refresh keeps
    /// the last provider catalog, while each returned snapshot is immutable.
    pub async fn tools(self: &Arc<Self>, root: &Path, config: &Value) -> Result<Value, ErrorBody> {
        self.tools_in(root, config, None, None).await
    }

    pub async fn session_catalog(
        self: &Arc<Self>,
        incoming: Option<&subc_protocol::scope::ScopeStamp>,
        params: &Value,
    ) -> Result<Value, ErrorBody> {
        let root = Path::new(params["callerDirectory"].as_str().unwrap_or(""));
        if incoming.is_some()
            || params["callerSession"]
                .as_str()
                .is_some_and(|session| !session.is_empty())
        {
            let scope = self.caller_preflight_scope(incoming, params)?;
            self.scoped_tools(root, &params["config"], &scope).await
        } else {
            self.tools(root, &params["config"]).await
        }
    }

    pub async fn scoped_tools(
        self: &Arc<Self>,
        root: &Path,
        config: &Value,
        scope: &crate::flow_relay::HeadScope,
    ) -> Result<Value, ErrorBody> {
        self.tools_in(root, config, Some(scope), None).await
    }

    #[cfg(any(test, feature = "test-support"))]
    pub async fn scoped_start_tools(
        self: &Arc<Self>,
        root: &Path,
        config: &Value,
        scope: &crate::flow_relay::HeadScope,
    ) -> Result<Value, ErrorBody> {
        self.scoped_start_tools_until(
            root,
            config,
            scope,
            crate::fetch_plan::production::launch_preflight_deadline(),
        )
        .await
    }

    pub async fn scoped_start_tools_until(
        self: &Arc<Self>,
        root: &Path,
        config: &Value,
        scope: &crate::flow_relay::HeadScope,
        deadline: tokio::time::Instant,
    ) -> Result<Value, ErrorBody> {
        use crate::fetch_plan::{
            preflight::{PreflightError, RequiredFetches},
            production::{retry_preflight_until, ComposeError},
        };
        let required = RequiredFetches::default();
        let last_error = Mutex::new(None);
        let result = retry_preflight_until(deadline, || async {
            required.reset();
            self.tools_in(root, config, Some(scope), Some(&required))
                .await
                .map_err(|error| {
                    let cause = required.error().unwrap_or_else(|| PreflightError::Refused {
                        module: "head tools".into(),
                        code: error.code.clone(),
                        message: error.message.clone(),
                        temporary: crate::fetch_plan::preflight::refusal_retry_class(
                            error.detail.as_ref(),
                        ),
                    });
                    *last_error.lock().unwrap() = Some(error);
                    ComposeError::Preflight(cause)
                })
        })
        .await;
        result.map_err(|error| {
            if let Some((provider, stage)) = required.unavailable_provider() {
                crate::runner_head::provider_late(&provider, stage)
            } else {
                last_error.into_inner().unwrap().unwrap_or_else(|| {
                    crate::head_tools::error("runner_head_plan_unavailable", error.to_string())
                })
            }
        })
    }

    async fn tools_in(
        self: &Arc<Self>,
        root: &Path,
        config: &Value,
        scope: Option<&crate::flow_relay::HeadScope>,
        required: Option<&crate::fetch_plan::preflight::RequiredFetches>,
    ) -> Result<Value, ErrorBody> {
        crate::project_root_guard::check_project_root(root, "head_tools::tools")?;
        let cache_key = discovery_key(root, scope);
        let cold = !self
            .catalogs
            .lock()
            .unwrap()
            .providers
            .contains_key(&cache_key);
        if let Some(required) = required {
            // Starts need a complete snapshot, which may retain a provider's
            // previous catalog while a fresh request is unavailable.
            let _guard = self.discovery_lock(&cache_key).await;
            self.refresh_in_checked(root, scope, Some(required)).await?;
        } else if cold {
            // Concurrent cold registrations must not freeze an empty snapshot
            // while the first registration is still discovering providers.
            let _guard = self.discovery_lock(&cache_key).await;
            let cold = !self
                .catalogs
                .lock()
                .unwrap()
                .providers
                .contains_key(&cache_key);
            if cold {
                for provider in self.refresh_in(root, scope).await {
                    eprintln!(
                        "[head-tools] catalog refresh: provider={} root={} cold registration finished with no catalog",
                        log_field(&provider),
                        log_field(&root.display().to_string()),
                    );
                }
            }
        } else if {
            let mut state = self.catalogs.lock().unwrap();
            let spawns = crate::runner_head_refresh::provider_spawns();
            let recent = state.refreshed.get(&cache_key).is_some_and(|(at, seen)| {
                *seen == spawns && at.elapsed() < BACKGROUND_REFRESH_INTERVAL
            });
            !recent && state.refreshing.insert(cache_key.clone())
        } {
            let relay = self.clone();
            let root = root.to_owned();
            let scope = scope.cloned();
            tokio::spawn(async move {
                relay.refresh_in(&root, scope.as_ref()).await;
            });
        }
        let mut state = self.catalogs.lock().unwrap();
        let tools = granted_tools(
            state.providers.entry(cache_key.clone()).or_default(),
            config,
        )?;
        let grants = crate::persona::tool_gate::head_provider_grants(config);
        let served_capabilities: std::collections::BTreeSet<String> = state.provider_capabilities
            [&cache_key]
            .values()
            .flatten()
            .map(String::as_str)
            .filter(|tag| crate::persona::tool_gate::HEAD_PROVIDER_CAPABILITIES.contains(tag))
            // A host learns of core's sidekick only when it asked for it.
            .filter(|tag| *tag != crate::worker_tools::SIDEKICK_CAPABILITY || grants.contains(tag))
            .map(str::to_owned)
            .collect();
        let snapshot = snapshot_key(root, &tools);
        let held = state
            .snapshots
            .values()
            .find(|held| *held.tools == tools)
            .map(|held| Arc::clone(&held.tools));
        state.snapshots.insert(
            snapshot.clone(),
            Snapshot {
                root: root.to_owned(),
                tools: held.unwrap_or_else(|| Arc::new(tools.clone())),
                carrier_tools: Default::default(),
            },
        );
        Ok(json!({"snapshot":snapshot, "tools":tools, "served_capabilities":served_capabilities}))
    }

    /// The head catalog at `root`, read the way registration reads it, when
    /// some provider serves one of `capabilities`, else `None`. Its projected
    /// tools identify the providers reached through core's head relay rather
    /// than through a host's own routes.
    pub async fn catalog_serving(
        self: &Arc<Self>,
        root: &Path,
        capabilities: &[&str],
        scope: &crate::flow_relay::HeadScope,
    ) -> Result<Option<Value>, ErrorBody> {
        let catalog = self.scoped_tools(root, &Value::Null, scope).await?;
        let served = catalog["served_capabilities"]
            .as_array()
            .is_some_and(|tags| tags.iter().any(|tag| capabilities.iter().any(|c| tag == c)));
        Ok(served.then_some(catalog))
    }

    #[cfg(any(test, feature = "test-support"))]
    pub async fn refresh(&self, root: &Path) -> BTreeSet<String> {
        self.refresh_in(root, None).await
    }

    pub async fn refresh_in(
        &self,
        root: &Path,
        scope: Option<&crate::flow_relay::HeadScope>,
    ) -> BTreeSet<String> {
        self.refresh_in_checked(root, scope, None)
            .await
            .expect("best-effort refresh does not refuse unavailable providers")
    }

    async fn refresh_in_checked(
        &self,
        root: &Path,
        scope: Option<&crate::flow_relay::HeadScope>,
        required: Option<&crate::fetch_plan::preflight::RequiredFetches>,
    ) -> Result<BTreeSet<String>, ErrorBody> {
        let cache_key = discovery_key(root, scope);
        // Read before any provider is asked, so a spawn during this refresh
        // still lets the next read refresh again.
        let spawns_at_start = crate::runner_head_refresh::provider_spawns();
        let mut missing_catalogs = BTreeSet::new();
        if let Some(required) = required {
            required.begin("subc", "module catalog");
        }
        let modules = self.port.modules().await;
        if let Some(required) = required {
            required.finish("subc", "module catalog", modules.is_err());
            if modules.is_err() {
                return Err(crate::runner_head::provider_late("subc", "module catalog"));
            }
        }
        if let Ok(modules) = modules {
            let mut seen_providers = BTreeSet::new();
            // A provider that answered but serves no catalog to heads any more
            // loses the one it served before: keeping the last catalog is
            // only for a provider that failed to answer.
            let withdraw = |id: &str| {
                let mut state = self.catalogs.lock().unwrap();
                if let Some(providers) = state.providers.get_mut(&cache_key) {
                    providers.remove(id);
                }
                if let Some(capabilities) = state.provider_capabilities.get_mut(&cache_key) {
                    capabilities.remove(id);
                }
            };
            for module in modules {
                let Some(id) = module["module_id"].as_str() else {
                    continue;
                };
                if !crate::fetch_plan::preflight::catalog_claims_tool_provider(
                    &[module.clone()],
                    id,
                ) {
                    continue;
                }
                if !seen_providers.insert(id.to_owned()) {
                    continue;
                }
                let retained = self
                    .catalogs
                    .lock()
                    .unwrap()
                    .providers
                    .get(&cache_key)
                    .is_some_and(|providers| providers.contains_key(id));
                if let Some(required) = required {
                    required.begin(id, "role.describe");
                }
                let description = if prefrontal_core::is_self(&id) {
                    // Core lists itself among the providers, and its answer
                    // depends only on the build, so read it here rather than
                    // asking itself over subc. Under a session scope that
                    // request is always refused: core's carrier check lets core
                    // only list its tools there (`carrier_ops::check`), so a
                    // head start, which needs every provider's answer, would
                    // wait out its whole budget and fail.
                    Ok(crate::forwarding_provider::role_describe())
                } else {
                    match scope {
                        Some(scope) => self.port.scoped_describe(id, root, scope).await,
                        None => self.port.describe(id, root).await,
                    }
                };
                if let Some(required) = required {
                    required.finish(id, "role.describe", description.is_err() && !retained);
                    if description.is_err() {
                        if retained {
                            continue;
                        }
                        return Err(crate::runner_head::provider_late(id, "role.describe"));
                    }
                }
                let description = description.ok();
                let invalid = description.as_ref().and_then(|raw| {
                    use cortexkit_role_tool_provider::describe::{check_describe, DescribeProblem};
                    check_describe(raw).err().filter(|problems| {
                        problems
                            .iter()
                            .any(|problem| *problem != DescribeProblem::MissingToolCapabilities)
                    })
                });
                if let Some(problems) = invalid {
                    eprintln!(
                        "[head-tools] catalog refresh: provider={} root={} invalid role.describe={:?}; catalog skipped",
                        log_field(id),
                        log_field(&root.display().to_string()),
                        problems,
                    );
                    missing_catalogs.insert(id.to_owned());
                    withdraw(id);
                } else {
                    if let Some(required) = required {
                        required.begin(id, "tool.catalog");
                    }
                    let result = self
                        .head_catalog(id, root, description.as_ref(), scope)
                        .await;
                    if let Some(required) = required {
                        required.finish(id, "tool.catalog", result.is_err() && !retained);
                    }
                    match result {
                        Ok(mut answer) if answer["tools"].is_array() => {
                            let tools = answer["tools"].as_array_mut().unwrap();
                            if tools.is_empty()
                                && self
                                    .catalogs
                                    .lock()
                                    .unwrap()
                                    .empty_catalog_logged
                                    .insert(id.to_owned())
                            {
                                eprintln!("[head-tools] provider={} listed no tools for heads; its relayed tools are left out", log_field(id));
                            }
                            tools.retain(|tool| {
                                crate::fetch_plan::preflight::catalog_tool_matches_capabilities(
                                    tool,
                                    crate::persona::tool_gate::HEAD_PROVIDER_CAPABILITIES,
                                )
                            });
                            // A provider's tags retire compatibility relays even
                            // when its tools are available only inside programs.
                            let capabilities = tools
                                .iter()
                                .flat_map(|tool| {
                                    tool["capabilities"]
                                        .as_array()
                                        .into_iter()
                                        .flatten()
                                        .filter_map(Value::as_str)
                                        .map(str::to_owned)
                                })
                                .collect();
                            tools.retain(|tool| {
                                crate::fetch_plan::preflight::catalog_tool_serves_classic(
                                    &module, tool,
                                )
                            });
                            let mut state = self.catalogs.lock().unwrap();
                            state
                                .provider_capabilities
                                .entry(cache_key.clone())
                                .or_default()
                                .insert(id.to_owned(), capabilities);
                            state.keep_answer(&cache_key, id, answer);
                        }
                        Ok(answer) => {
                            let keys = answer
                                .as_object()
                                .map(|object| {
                                    object
                                        .keys()
                                        .map(|key| log_field(key))
                                        .collect::<Vec<_>>()
                                        .join(", ")
                                })
                                .unwrap_or_default();
                            eprintln!(
                            "[head-tools] catalog refresh: provider={} root={} answered without a tools array (keys: {})",
                            log_field(id),
                            log_field(&root.display().to_string()),
                            keys,
                        );
                            missing_catalogs.insert(id.to_owned());
                        }
                        Err(error) => {
                            if required.is_some() && !retained {
                                return Err(crate::runner_head::provider_late(id, "tool.catalog"));
                            }
                            let (code, message) = error
                                .split_once(": ")
                                .unwrap_or(("catalog_error", error.as_str()));
                            eprintln!(
                                "[head-tools] catalog refresh: provider={} root={} failed: {}: {}",
                                log_field(id),
                                log_field(&root.display().to_string()),
                                log_field(code),
                                log_field(message),
                            );
                            missing_catalogs.insert(id.to_owned());
                        }
                    }
                }
                if let Some(description) = description {
                    if late_results::declared(&description) {
                        self.catalogs
                            .lock()
                            .unwrap()
                            .late_providers
                            .insert(id.into());
                    }
                }
            }
            // A module no longer listed as a tool provider serves nothing.
            let mut state = self.catalogs.lock().unwrap();
            if let Some(providers) = state.providers.get_mut(&cache_key) {
                providers.retain(|id, _| seen_providers.contains(id));
            }
            if let Some(capabilities) = state.provider_capabilities.get_mut(&cache_key) {
                capabilities.retain(|id, _| seen_providers.contains(id));
            }
        }
        let mut state = self.catalogs.lock().unwrap();
        state.providers.entry(cache_key.clone()).or_default();
        state
            .provider_capabilities
            .entry(cache_key.clone())
            .or_default();
        state.refreshing.remove(&cache_key);
        state
            .refreshed
            .insert(cache_key, (tokio::time::Instant::now(), spawns_at_start));
        Ok(missing_catalogs)
    }

    pub async fn serve(
        &self,
        incoming: Option<&subc_protocol::scope::ScopeStamp>,
        params: &Value,
        directory: &dyn HeadDirectory,
    ) -> Result<Value, ErrorBody> {
        let name = params["name"]
            .as_str()
            .ok_or_else(|| error("invalid_request", "a head tool call carries no tool name"))?;
        let session = params["callerSession"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                error(
                    "invalid_request",
                    format!("{name}: callerSession is required"),
                )
            })?;
        let head = directory
            .resolve_head(session)
            .map_err(|e| error(e.code(), e.message(name)))?;
        let turn_generation = self.turn_generation(session);
        let root = Path::new(params["callerDirectory"].as_str().unwrap_or(""));
        crate::project_root_guard::check_project_root(root, "head_tools::serve")?;
        let key = params["snapshot"].as_str().ok_or_else(|| {
            error(
                "provider_snapshot_reregister_required",
                format!("{name}: the call names no tool catalog snapshot"),
            )
        })?;
        let tool = {
            let state = self.catalogs.lock().unwrap();
            let snapshot = params["snapshot"]
                .as_str()
                .and_then(|key| state.snapshots.get(key))
                .filter(|snapshot| snapshot.root == root)
                .ok_or_else(|| {
                    error(
                        "provider_snapshot_unavailable",
                        format!("{name}: the registered provider snapshot is unavailable"),
                    )
                })?;
            snapshot
                .tools
                .iter()
                .find(|t| t["name"] == name)
                .cloned()
                .ok_or_else(|| {
                    error(
                        "provider_tool_not_granted",
                        format!("{name}: not granted to this head"),
                    )
                })?
        };
        let module = tool["module_id"].as_str().unwrap();
        crate::outbound_scope::check_stamp(incoming, module).map_err(|e| e.error_body())?;
        let context = crate::relay_custody::context(
            &self.store,
            params,
            session,
            &head.harness,
            root,
            json!({"agentProjectId":head.agent_id,"result_format":tool.get("result_format"),"generic_provider":true}),
        )
        .map_err(|e| error("relay_record_unavailable", e))?;
        if crate::relay_custody::scope_kind(&context) != Some(subc_protocol::scope::ScopeKind::Head)
        {
            return Err(error(
                "provider_head_scope_unavailable",
                format!("{name}: a live head scope is required; nothing was sent"),
            ));
        }
        crate::relay_custody::selector(&context, module)?;
        // The snapshot this call names is the head's own registered tool set.
        // A host that re-registers gets a new snapshot, and this binding moves
        // to it only on that head's next relayed call.
        self.bind_head_snapshot(format!("{}:{session}", head.harness), key);
        let core_sidekick = is_core_sidekick(module, name);
        // Core's sidekick works in the calling session's own directory, which
        // may differ from the registration root the snapshot is keyed by.
        let caller_session_directory = if core_sidekick {
            caller_session_directory(name, params)?
        } else {
            None
        };
        let arguments = params
            .get("arguments")
            .filter(|v| v.is_object())
            .ok_or_else(|| {
                error(
                    "invalid_request",
                    format!("{name}: arguments object is required"),
                )
            })?;
        let (record, fresh) = self
            .store
            .begin_relay(
                module,
                name,
                &context,
                &json!({"name":name,"arguments":arguments}),
                crate::relay_custody::now_ms(),
            )
            .map_err(|e| error("relay_record_unavailable", e.to_string()))?;
        if !fresh {
            if record.result_cleared {
                return Err(error(
                    prefrontal_core_store::relay_record::RESULT_NO_LONGER_HELD,
                    "result no longer held",
                ));
            }
            return record.result.ok_or_else(|| {
                error(
                    "provider_outcome_unknown",
                    format!("{name}: the call may have run; it will not be re-sent"),
                )
            });
        }
        let tracking = self.track_call_since(&record, turn_generation);
        let control = Some(Arc::clone(&tracking.control));
        let mut frame = json!({"name":name,"arguments":arguments,"call_key":record.call_key()});
        if let Some(directory) = &caller_session_directory {
            frame["caller_session_directory"] = json!(directory);
        }
        crate::relay_custody::stamp_provider_origin(&mut frame, &context);
        let wait = reply_wait(&tool);
        let deadline = tokio::time::Instant::now() + wait;
        let sent = AtomicBool::new(false);
        let work = async {
            if directory.resolve_head(session).ok().as_ref() != Some(&head) {
                return Err(CallFailure::NotSent(
                    "head residence changed before dispatch".into(),
                ));
            }
            let frame = serde_json::to_vec(&frame).unwrap();
            self.port
                .call_bounded(module, &context, frame, &sent, true, control.clone(), wait)
                .await
        };
        let cancellable = async {
            if let Some(control) = &control {
                tokio::select! {
                    biased;
                    () = control.cancelled() => Err(CallFailure::Unknown("the calling head's turn stopped".into())),
                    answer = work => answer,
                }
            } else {
                work.await
            }
        };
        let result = tokio::time::timeout_at(deadline, cancellable).await;
        let reply_lost = result.is_err() && sent.load(Ordering::SeqCst);
        let answer = match result {
            Ok(answer) => answer,
            Err(_) if !sent.load(Ordering::SeqCst) => Err(CallFailure::NotSent(
                "connection or route open timed out".into(),
            )),
            Err(_) => Err(CallFailure::Unknown("reply timed out".into())),
        };
        if reply_lost {
            eprintln!(
                "[head-tools] relay_reply_lost session={} provider={} tool={} call_key={} wait_ms={}",
                log_field(session), log_field(module), log_field(name), record.call_key(), wait.as_millis(),
            );
        }
        // This check fixes the call's outcome: a stop seen here wins over
        // whatever the provider replied, and a stop after it changes nothing.
        if control.as_ref().is_some_and(|control| control.is_stopped()) {
            // Core's sidekick may already have replied `pending` and recorded
            // a background request. End that request too, so the stopped
            // turn gets no later answer.
            if core_sidekick {
                if let Some(inflight) = &self.sidekick_inflight {
                    inflight.stop_call(&record.call_key(), |request_id| {
                        self.store
                            .cancel_sidekick_item(request_id, crate::clock::now_ms())
                            .map_err(|error| error.to_string())
                    });
                }
            }
            return Err(error("turn_stopped", "the calling head's turn stopped"));
        }
        match answer {
            Ok(answer) => {
                let held = self
                    .catalogs
                    .lock()
                    .unwrap()
                    .late_providers
                    .contains(module)
                    && late_results::is_held(&answer);
                self.store
                    .finish_relay(
                        &record.id,
                        if held { "held" } else { "completed" },
                        &answer,
                        held,
                    )
                    .and_then(|_| self.store.mark_relay_delivered(&record.id))
                    .map_err(|e| error("relay_record_unavailable", e.to_string()))?;
                // A held codemode reply means the run outlives this call. A stop
                // may land after the transport received that reply but before
                // its durable handoff from Cancel to keyed withdrawal.
                if held && name == "codemode" && self.turn_generation(session) != turn_generation {
                    self.stop_codemode_runs(session)?;
                }
                Ok(answer)
            }
            Err(CallFailure::NotSent(reason)) => {
                self.store
                    .finish_relay(
                        &record.id,
                        "not_sent",
                        &json!({"outcome":"not_sent"}),
                        false,
                    )
                    .map_err(|e| error("relay_record_unavailable", e.to_string()))?;
                Err(error(
                    "provider_not_sent",
                    format!("{name}: not sent: {reason}"),
                ))
            }
            Err(CallFailure::Unknown(_)) if reply_lost => Err(error(
                "relay_reply_lost",
                format!(
                    "{name}: no reply within {} ms; the call may have run and will not be re-sent",
                    wait.as_millis()
                ),
            )),
            Err(CallFailure::Unknown(reason)) => Err(error(
                "provider_outcome_unknown",
                format!("{name}: may have run: {reason}; it will not be re-sent"),
            )),
        }
    }
}
