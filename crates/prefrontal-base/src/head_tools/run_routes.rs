//! Keeps a head's own provider routes open while a codemode run under that
//! head is live.
//!
//! A provider that serves codemode runs (Cerebellum, for one) admits a run's
//! route only while the run's parent head has a live route of its own to that
//! provider, stamped with the same scope ref and epoch the run names as its
//! parent. It checks this when the run binds and again on every request the
//! run sends. For providers reached through core's head relay, core opens that
//! route when it publishes the run scope and keeps it open until the run ends.
//! Providers reached directly by the host keep their host-owned routes; opening
//! another route with core's principal can make the run's access ambiguous.
//!
//! Nothing in core or the subc client closes an idle head route. The route
//! still ends when its connection is dropped (core drops the head relay's
//! shared connection after a transport failure on any head call), or when the
//! provider restarts. So each run holds a lease on the connection it ensured
//! its routes on, and re-ensures them on a fixed cadence: a route that is
//! still open is reused from the client's route cache without any request,
//! and one that closed is opened again under the run's parent epoch.

use super::{error, HeadTools, Port, RouteLease};
use futures_util::future::FutureExt;
use prefrontal_core_store::relay_record::RelayContext;
use prefrontal_core_store::run_scope::RunScopeLifecycle;
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::{Arc, Weak};
use std::time::Duration;
use subc_protocol::ErrorBody;

/// How long one route open may take before the run goes ahead without it.
pub const ENSURE_WAIT: Duration = Duration::from_secs(5);
/// How often a live run re-ensures its parent routes.
pub const REFRESH_EVERY: Duration = Duration::from_secs(15);

/// The head routes one codemode run depends on.
pub struct RunParentRoutes {
    pub run_id: String,
    /// The head's relay context at the run's parent scope ref and epoch, never
    /// a newer epoch: a provider refuses a parent route whose stamp differs
    /// from the run's parent pointer.
    pub context: RelayContext,
    /// Providers whose tools the run's catalog lists.
    pub providers: Vec<String>,
    /// Time left until the run scope expires.
    pub expires_in: Duration,
}

impl RunParentRoutes {
    fn parent(&self) -> Option<(&str, u64)> {
        let scope = self.context.scope.as_ref()?;
        Some((scope["ref"].as_str()?, scope["scope_epoch"].as_u64()?))
    }
}

/// Where the run's parent routes are ensured. A provider keys what a head
/// holds (a claimed browser tab, for one) by the route the head's call arrived
/// on, so the run must hold that very route, not open a second one beside it.
/// Providers reached through core use the head relay's port route; providers
/// reached directly by the host keep the host-owned routes.
#[derive(Clone)]
struct Ensurers {
    port: Arc<dyn Port>,
    tools: Weak<HeadTools>,
}

impl Ensurers {
    /// The providers this head reaches through core. The head's catalog is a
    /// snapshot, except that its first read for a scope asks every provider in
    /// place, so one read serves all providers of a run.
    async fn relayed(&self, context: &RelayContext) -> Result<Arc<BTreeSet<String>>, ErrorBody> {
        // Only head runs come here: a worker's runner reaches its providers
        // directly, so core holds no routes for worker runs
        // (`codemode_scope::hold_parent_routes`).
        let Some(tools) = self.tools.upgrade() else {
            return Ok(Arc::default());
        };
        let scope = tools.context_preflight_scope(context)?;
        let catalog = tools
            .catalog_serving(
                Path::new(&context.project_root),
                crate::persona::tool_gate::HEAD_PROVIDER_CAPABILITIES,
                &scope,
            )
            .await?;
        Ok(Arc::new(
            catalog
                .iter()
                .flat_map(|catalog| catalog["tools"].as_array().into_iter().flatten())
                .filter_map(|tool| tool["module_id"].as_str().map(str::to_owned))
                .collect(),
        ))
    }
}

impl HeadTools {
    /// Handle Basal's sidekick run calls before ordinary tool dispatch. Private
    /// relay names still refuse when a caller has no sidekick run.
    pub async fn sidekick_program_tool_call(
        &self,
        route: sidekick_run::Route<'_>,
        name: &str,
        arguments: &Value,
        schema_pin: &Value,
        now: i64,
        keepalive: Option<std::sync::Arc<dyn crate::call_keepalive::Keepalive>>,
    ) -> Option<Result<Value, ErrorBody>> {
        let stamp = route.stamp.filter(|stamp| {
            stamp.kind == subc_protocol::scope::ScopeKind::Ephemeral
                && is_sidekick_run(&self.store, &stamp.scope_ref)
        });
        let Some(stamp) = stamp else {
            return sidekick_run::is_relay_op(name).then(|| Err(sidekick_run::route_refusal()));
        };
        // Metadata uses Basal's run-specific bind; program calls instead reuse
        // the invoking session's bind identity under the same run scope.
        if !sidekick_run::carries_program(route.carrier, stamp)
            || (matches!(name, "role.describe" | "tool.catalog")
                && !sidekick_run::authenticates_catalog(&route, stamp))
        {
            return Some(Err(sidekick_run::route_refusal()));
        }
        Some(
            self.relay_sidekick_run_call_with_keepalive(
                &stamp.scope_ref,
                stamp.scope_epoch,
                name,
                arguments,
                schema_pin,
                now,
                keepalive,
            )
            .await,
        )
    }

    /// Ensure the head's route to providers the head reaches through core,
    /// each within [`ENSURE_WAIT`], then keep them open until the run ends. A provider
    /// whose route does not open is logged once and left out; the run still
    /// opens, and the executor treats that provider's refusal as recoverable.
    pub async fn hold_run_parent_routes(self: &Arc<Self>, hold: RunParentRoutes) {
        {
            let mut held = self.run_parent_routes.lock().unwrap();
            held.retain(|_, task| !task.is_finished());
            if held.contains_key(&hold.run_id) {
                return;
            }
        }
        let ensurers = Ensurers {
            port: Arc::clone(&self.port),
            tools: Arc::downgrade(self),
        };
        let mut failing = BTreeSet::new();
        let mut leases = BTreeMap::new();
        ensure_all(&ensurers, &hold, &mut leases, &mut failing).await;
        let run_id = hold.run_id.clone();
        let task = tokio::spawn(keep(
            ensurers,
            Arc::clone(&self.store),
            hold,
            leases,
            failing,
        ));
        if let Some(previous) = self.run_parent_routes.lock().unwrap().insert(run_id, task) {
            previous.abort();
        }
    }

    /// Stop keeping the run's parent routes open. The routes themselves stay
    /// open: they are the head's own routes, shared with its direct calls.
    pub fn release_run_parent_routes(&self, run_id: &str) {
        if let Some(task) = self.run_parent_routes.lock().unwrap().remove(run_id) {
            task.abort();
        }
    }
}

/// Ensure every provider's route at once. A success replaces that provider's
/// lease; a failure keeps the previous lease, if any, and logs one line the
/// first time the provider fails in a row.
async fn ensure_all(
    ensurers: &Ensurers,
    hold: &RunParentRoutes,
    leases: &mut BTreeMap<String, RouteLease>,
    failing: &mut BTreeSet<String>,
) {
    let relayed = ensurers.relayed(&hold.context).shared();
    let attempts = hold.providers.iter().map(|module| {
        let relayed = relayed.clone();
        async move {
            let ensure = async {
                if !relayed.await?.contains(module) {
                    return Ok(None);
                }
                ensurers
                    .port
                    .ensure_head_route(module, &hold.context)
                    .await
                    .map(Some)
            };
            let result = tokio::time::timeout(ENSURE_WAIT, ensure)
                .await
                .unwrap_or_else(|_| {
                    Err(error(
                        "provider_not_sent",
                        format!(
                            "the route open did not finish within {} s",
                            ENSURE_WAIT.as_secs()
                        ),
                    ))
                });
            (module, result)
        }
    });
    for (module, result) in futures_util::future::join_all(attempts).await {
        match result {
            Ok(Some(lease)) => {
                failing.remove(module);
                leases.insert(module.clone(), lease);
            }
            Ok(None) => {
                failing.remove(module);
                leases.remove(module);
            }
            Err(failure) => {
                if failing.insert(module.clone()) {
                    eprintln!(
                        "[head-tools] codemode run {}: head route to provider={} not opened: {}: {}",
                        super::log_field(&hold.run_id),
                        super::log_field(module),
                        super::log_field(&failure.code),
                        super::log_field(&failure.message),
                    );
                }
            }
        }
    }
}

/// Whether the run is still running and its parent head scope is still live
/// at the epoch the run names. A store read failure proves neither, so the
/// routes are kept until the next pass.
fn run_still_live(store: &AlfonsoCoreStore, hold: &RunParentRoutes) -> bool {
    let Some((parent_ref, parent_epoch)) = hold.parent() else {
        return false;
    };
    let run = match store.owned_run_scope(&hold.run_id) {
        Ok(run) => run,
        Err(_) => return true,
    };
    if !run.is_some_and(|run| run.lifecycle == RunScopeLifecycle::Running && !run.end_settled) {
        return false;
    }
    match store.session_scope_for_ref(parent_ref) {
        Ok(scope) => scope
            .is_some_and(|scope| scope.removed_at.is_none() && scope.scope_epoch == parent_epoch),
        Err(_) => true,
    }
}

async fn keep(
    ensurers: Ensurers,
    store: Arc<AlfonsoCoreStore>,
    hold: RunParentRoutes,
    mut leases: BTreeMap<String, RouteLease>,
    mut failing: BTreeSet<String>,
) {
    let until = tokio::time::Instant::now() + hold.expires_in;
    loop {
        tokio::time::sleep_until((tokio::time::Instant::now() + REFRESH_EVERY).min(until)).await;
        if tokio::time::Instant::now() >= until || !run_still_live(&store, &hold) {
            return;
        }
        ensure_all(&ensurers, &hold, &mut leases, &mut failing).await;
    }
}

// ---------------------------------------------------------------------------
// Program calls of a sidekick session's codemode runs
//
// A sidekick map or explore session's program catalog names core as the
// module of every tool (`codemode_scope::sidekick_catalog`), so Basal sends
// each program call here, stamped with the run's scope. Core checks the call
// against the run's stored catalog before anything is sent, runs core's own
// reader tools at the session's binding root, sends every other tool to its
// provider under the sidekick session's own scope (the route its direct calls
// take), and records the lines each successful read returned against the
// task that ran the program, so the task's citation check counts them.

/// Longest one relayed core reader call may take, as for the session's own.

/// The prefix of a codemode run's scope ref; the rest is its run id.
use crate::codemode_scope::sidekick_run::{self, RUN_SCOPE_PREFIX};

fn not_live(message: impl Into<String>) -> ErrorBody {
    error("run_not_live", message.into())
}

/// Whether `scope_ref` names a codemode run whose invoking scope is a sidekick
/// session's. Core's tool route sends such calls to
/// [`HeadTools::relay_sidekick_run_call`].
pub fn is_sidekick_run(store: &AlfonsoCoreStore, scope_ref: &str) -> bool {
    let Some(run_id) = scope_ref.strip_prefix(RUN_SCOPE_PREFIX) else {
        return false;
    };
    matches!(store.owned_run_scope(run_id), Ok(Some(run))
        if matches!(store.sidekick_scope_binding(&run.invoking_ref), Ok(Some(_))))
}

/// Core's route to a provider doesn't negotiate `tool-result/v1`, so an error
/// can arrive without `errorCode`. Basal drops such a reply as unreadable, and
/// the program then never learns what went wrong.
fn name_the_error(reply: &mut Value) {
    if reply["isError"] != Value::Bool(true) || reply["errorCode"].is_string() {
        return;
    }
    let code = [&reply["structuredContent"]["code"], &reply["code"]]
        .into_iter()
        .find_map(Value::as_str)
        .filter(|code| {
            code.starts_with(|c: char| c.is_ascii_lowercase())
                && code
                    .chars()
                    .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
        })
        .unwrap_or("tool_error")
        .to_owned();
    reply["errorCode"] = json!(code);
}

/// The text a tool reply returned, when it succeeded.
fn reply_text(reply: &Value) -> Option<String> {
    if reply["isError"] == Value::Bool(true) {
        return None;
    }
    if let Some(text) = reply.as_str() {
        return Some(text.to_owned());
    }
    let parts: Vec<&str> = reply["content"]
        .as_array()?
        .iter()
        .filter(|part| part["type"] == "text")
        .filter_map(|part| part["text"].as_str())
        .collect();
    (!parts.is_empty()).then(|| parts.join("\n"))
}

impl HeadTools {
    /// Serve one program call of a sidekick session's codemode run, stamped
    /// with that run's scope (`scope_ref` at `scope_epoch`). A tool the run's
    /// catalog does not list is refused before anything is sent or run.
    pub async fn relay_sidekick_run_call(
        &self,
        scope_ref: &str,
        scope_epoch: u64,
        name: &str,
        arguments: &Value,
        schema_pin: &Value,
        now: i64,
    ) -> Result<Value, ErrorBody> {
        self.relay_sidekick_run_call_with_keepalive(
            scope_ref,
            scope_epoch,
            name,
            arguments,
            schema_pin,
            now,
            None,
        )
        .await
    }

    pub async fn relay_sidekick_run_call_with_keepalive(
        &self,
        scope_ref: &str,
        scope_epoch: u64,
        name: &str,
        arguments: &Value,
        schema_pin: &Value,
        now: i64,
        keepalive: Option<std::sync::Arc<dyn crate::call_keepalive::Keepalive>>,
    ) -> Result<Value, ErrorBody> {
        let run_id = scope_ref
            .strip_prefix(RUN_SCOPE_PREFIX)
            .ok_or_else(|| not_live("the call's scope is not a codemode run"))?;
        let store_error =
            |e: prefrontal_core_store::CoreStoreError| error("store_unavailable", e.to_string());
        let run = self
            .store
            .owned_run_scope(run_id)
            .map_err(store_error)?
            .filter(|run| {
                run.lifecycle == RunScopeLifecycle::Running
                    && !run.end_settled
                    && run.scope_epoch == scope_epoch as i64
                    && run.expires_at_ms > now
            })
            .ok_or_else(|| not_live("this program's run has ended"))?;
        let binding = self
            .store
            .sidekick_scope_binding(&run.invoking_ref)
            .map_err(store_error)?
            .ok_or_else(|| not_live("this program's run is not a sidekick task's"))?;
        let session_live = self
            .store
            .session_scope_for_ref(&run.invoking_ref)
            .map_err(store_error)?
            .is_some_and(|scope| {
                scope.removed_at.is_none() && scope.scope_epoch == run.invoking_epoch
            });
        if !session_live || binding.expires_at_ms.is_some_and(|expiry| expiry <= now) {
            return Err(not_live("the sidekick task this program ran for has ended"));
        }
        if matches!(name, "role.describe" | "tool.catalog") {
            let tools = serde_json::from_str::<Vec<sidekick_run::FrozenTool>>(&run.catalog_json)
                .map_err(|_| sidekick_run::route_refusal())?;
            return sidekick_run::answer_metadata(&tools, name, arguments);
        }
        let catalog: Vec<Value> = serde_json::from_str(&run.catalog_json)
            .map_err(|e| error("store_unavailable", format!("corrupt run catalog: {e}")))?;
        let tool = catalog
            .iter()
            .find(|tool| tool["op"] == name)
            .ok_or_else(|| {
                error(
                    "tool_not_in_run_catalog",
                    format!("{name} is not in this program's catalog; nothing was sent"),
                )
            })?;
        let name = tool["tool"]
            .as_str()
            .ok_or_else(|| not_live("corrupt run catalog"))?;
        if let Some(definition) = tool.get("definition") {
            // HELLO can declare only a generic object for a repository relay;
            // the selected provider's exact input schema is frozen per run.
            crate::forwarding_provider::validate_arguments(&definition["input_schema"], arguments)?;
        }
        let root = std::path::PathBuf::from(&binding.binding_root);
        let reply = if crate::forwarding_provider::reader_tools::NAMES.contains(&name) {
            if !schema_pin.is_null() {
                use crate::forwarding_provider as forwarding;
                let tool = forwarding::local_catalog_tool(name)
                    .ok_or_else(|| crate::tool_provider_errors::unknown_tool(name))?;
                forwarding::check_owned_call_pin(schema_pin, &tool)?;
            }
            let text = crate::forwarding_provider::reader_tools::execute_tool_call(
                self.store.clone(),
                root.clone(),
                name.to_owned(),
                arguments.clone(),
                crate::forwarding_provider::reader_tools::ReaderScope::Bound,
                keepalive,
            )
            .await;
            match text {
                Ok(outcome) => crate::tool_result_pages::reader_result(outcome, None),
                Err(outcome) => {
                    crate::tool_result_pages::reader_result(outcome, Some("reader_tool_failed"))
                }
            }
        } else {
            let tools: Value = serde_json::from_str(&binding.tools_json)
                .map_err(|e| error("store_unavailable", format!("corrupt tool binding: {e}")))?;
            let module = tool["provider"]
                .as_str()
                .or_else(|| tools[name].as_str())
                .ok_or_else(|| {
                    error(
                        "tool_not_in_run_catalog",
                        format!("{name} has no provider for this session; nothing was sent"),
                    )
                })?;
            // The sidekick session's own route: its Broca tool-route identity
            // at its binding root, under its own worker scope.
            let context = RelayContext {
                session: binding.session.clone(),
                harness: crate::llm_runner_consumer::BROCA_TOOL_ROUTE_HARNESS.into(),
                project_root: binding.binding_root.clone(),
                project_id: None,
                facts: json!({}),
                scope: Some(json!({
                    "owner": {"kind":"reserved", "module_id":prefrontal_core::MODULE_ID},
                    "ref": run.invoking_ref, "scope_epoch": run.invoking_epoch, "kind": "worker",
                })),
                origin: None,
            };
            let frame = crate::aft_direct::reader_tool_call_frame(name, arguments)
                .map_err(|e| error("invalid_request", e.to_string()))?;
            let sent = std::sync::atomic::AtomicBool::new(false);
            let answer = self
                .port
                .call(module, &context, frame, &sent)
                .await
                .map_err(|failure| match failure {
                    super::CallFailure::NotSent(message) => error("provider_not_sent", message),
                    super::CallFailure::Unknown(message) => {
                        error("provider_outcome_unknown", message)
                    }
                })?;
            if answer["outcome"] == "provider_error" {
                let refusal = serde_json::from_value(answer["error"].clone())
                    .map_err(|e| error("invalid_response", e.to_string()))?;
                return Err(refusal);
            }
            let mut reply = serde_json::from_str(answer["replyJson"].as_str().unwrap_or(""))
                .map_err(|e| error("invalid_response", e.to_string()))?;
            name_the_error(&mut reply);
            reply
        };
        if let Some(text) = reply_text(&reply) {
            let reads = crate::sidekick::lanes::reads::from_calls(
                &root,
                std::iter::once((name, arguments, text.as_str())),
            );
            if !reads.is_empty() {
                let recorded = serde_json::to_string(&reads)
                    .map_err(|e| e.to_string())
                    .and_then(|json| {
                        self.store
                            .record_sidekick_relay_read(
                                &binding.request_id,
                                binding.task_position,
                                run_id,
                                &json,
                            )
                            .map_err(|e| e.to_string())
                    });
                if let Err(failure) = recorded {
                    // The program still gets its result; the task's citation
                    // check then lacks these lines, as if the read never ran.
                    eprintln!(
                        "[head-tools] sidekick run {}: read not recorded: {}",
                        super::log_field(run_id),
                        super::log_field(&failure),
                    );
                }
            }
        }
        Ok(reply)
    }
}

#[cfg(test)]
#[path = "sidekick_run_tests.rs"]
pub(crate) mod sidekick_run_tests;

#[cfg(test)]
impl HeadTools {
    /// One pass of a run's keeper for `hold`, exactly as the keeper makes it
    /// every [`REFRESH_EVERY`]; returns the providers it now holds a route to.
    pub async fn recheck_run_parent_routes_for_test(
        self: &Arc<Self>,
        hold: &RunParentRoutes,
    ) -> Vec<String> {
        let ensurers = Ensurers {
            port: Arc::clone(&self.port),
            tools: Arc::downgrade(self),
        };
        let (mut leases, mut failing) = (BTreeMap::new(), BTreeSet::new());
        ensure_all(&ensurers, hold, &mut leases, &mut failing).await;
        leases.into_keys().collect()
    }
}
