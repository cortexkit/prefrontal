//! The production side of `runner_head.adopt`: the head's scoped route to its
//! runner, plan composition for the head, and the stored binding. The rules
//! for what is sent live in [`crate::runner_head`].

use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use prefrontal_core_store::hire_request::ROOTLESS_WORKSPACE_UNAVAILABLE;
use prefrontal_core_store::runner_head::RunnerHeadAdmissionError;
use prefrontal_core_store::runner_head_typed::PreparedFirstSend;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{json, Value};
use subc_client_rs::{CallError, CallOptions, ScopeSelector};
use subc_protocol::{BindIdentity, ErrorBody, RouteTarget};

use crate::catalog_follower::CatalogConsumer;
use crate::fetch_plan::plan::{head_persona_item, RunnerCapabilities, SessionKind};
use crate::fetch_plan::production::HeadCompaction;
use crate::flow_relay::{FlowScopeDirectory, HeadScope};
use crate::manager_runtime::ManagerRuntime;

mod agent_move;
#[cfg(any(test, feature = "test-support"))]
pub use agent_move::{check_move_providers, find_archived_chat};
mod switch_harness;
pub(crate) use agent_move::new_runner_session_id;
#[cfg(any(test, feature = "test-support"))]
pub use agent_move::send_moved_plan;
mod agent_persona;
#[cfg(test)]
pub(crate) use agent_persona::tests as agent_persona_tests;
pub(crate) use agent_persona::{default_apply, outgoing_flows, refresh_policy, switch_refusal};
mod port;
use crate::runner_head::{
    call_error, declares_group, decode_prepare_request, decode_request, decode_start_request,
    load_prepared_plan, prepared_plan_path, resolve_prepare_request, select_prepared_plan,
    start_and_adopt_classified, write_prepared_plan, AdoptRequest, PreparedRunnerHeadPlan,
    RunnerHeadPort, OP_ROLE_DESCRIBE,
};

mod approval;
mod configured_plan;
mod core_tools;
mod diagnostics;
mod flush;
mod fresh_session;
mod history_port;
#[path = "import_run/mod.rs"]
mod import_run;
mod imported_chat;
mod model_change_costs;
mod move_wait;
pub(crate) mod option_delivery;
mod plan_control_binding;
mod plan_refresh;
mod plan_refusal;
mod refresh;
use plan_refusal::log_runner_head_plan_refusal;
#[cfg(test)]
use plan_refusal::runner_head_plan_provider_sets;
mod send;
pub(crate) mod session_hold;
mod start_placement;
pub(crate) mod start_plan;
mod subscription_reconcile;
mod tool_refetch;
use crate::runner_head_refresh::scope_parking;
use plan_control_binding::PlanControl;
#[cfg(any(test, feature = "test-support"))]
pub use plan_refresh::spawn_session_hold_reconcile_for_test;
pub use plan_refresh::spawn_watcher;
pub(crate) use plan_refresh::Returns;
use plan_refresh::{admission_error, RESIDENCE_CHANGED};

/// A host start launches an OpenCode instance and loads the head's history,
/// so it gets longer than an ordinary module call.
const RUNNER_HEAD_CALL_TIMEOUT: Duration = Duration::from_secs(120);

const HISTORY_ROUTE_IDLE: Duration = Duration::from_secs(120);
const HISTORY_ROUTE_LIMIT: usize = 16;

/// Require a delivery receipt before retiring a prompt such as an onboarding
/// handoff. Durable acceptance, even with a run id, does not prove host delivery.
pub fn prompt_delivery_result(reply: Result<Value, ErrorBody>) -> Result<(), String> {
    use crate::inbox::runner_head::{verdict, Verdict};
    use cortexkit_role_llm_runner::send::DeliveredAs;
    match verdict(&reply) {
        Verdict::Refused(reason) | Verdict::Unknown(reason) => Err(reason),
        Verdict::Landed => {
            let reply = reply.expect("admitted reply");
            if reply["state"] == "pending" {
                return Err(
                    "session.send is still pending; prompt delivery is not confirmed".into(),
                );
            }
            match reply["delivered"]["as"].as_str().map(DeliveredAs::parse) {
                Some(DeliveredAs::Step | DeliveredAs::Turn) => Ok(()),
                _ => Err(
                    "session.send has not confirmed prompt delivery with a step or turn receipt"
                        .into(),
                ),
            }
        }
    }
}

#[derive(Clone, PartialEq, Eq)]
pub struct HistoryRouteKey {
    agent_id: String,
    session: String,
    runner_module: String,
    project_root: PathBuf,
}

struct CachedHistoryPort {
    scope: HeadScope,
    port: Box<dyn HistoryPort>,
    last_used: tokio::time::Instant,
}

type HistorySlot = Arc<tokio::sync::Mutex<Option<CachedHistoryPort>>>;

/// Only history import and view installation share these routes. A cached
/// transport must not own the runtime, which itself owns this cache.
#[derive(Default)]
pub(crate) struct HistoryRouteCache {
    entries: Mutex<Vec<(HistoryRouteKey, HistorySlot)>>,
}

impl HistoryRouteCache {
    pub(crate) fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.measured("runner_head.history_routes", &self.entries, |entries, _| {
            const EACH: usize = 1024;
            (entries.len(), entries.len() * EACH)
        });
    }
}

impl HistoryRouteCache {
    fn slot(&self, key: HistoryRouteKey) -> HistorySlot {
        let mut entries = self.entries.lock().unwrap();
        entries.retain(|(_, slot)| {
            Arc::strong_count(slot) > 1
                || slot.try_lock().ok().is_some_and(|entry| {
                    entry
                        .as_ref()
                        .is_some_and(|port| port.last_used.elapsed() < HISTORY_ROUTE_IDLE)
                })
        });
        if let Some((_, slot)) = entries.iter().find(|(candidate, _)| *candidate == key) {
            return Arc::clone(slot);
        }
        if entries.len() == HISTORY_ROUTE_LIMIT {
            entries.remove(0);
        }
        let slot = Arc::new(tokio::sync::Mutex::new(None));
        entries.push((key, Arc::clone(&slot)));
        slot
    }
}

#[async_trait]
pub trait HistoryPort: Send + Sync {
    async fn call(&self, method: &str, body: Value) -> Result<Value, CallError>;
}

#[async_trait]
pub trait HistoryPortFactory: Send + Sync {
    async fn open(
        &self,
        runtime: &ManagerRuntime,
        key: &HistoryRouteKey,
        method: &str,
    ) -> Result<Box<dyn HistoryPort>, ErrorBody>;
}

struct SubcHistoryPortFactory;

#[async_trait]
impl HistoryPortFactory for SubcHistoryPortFactory {
    async fn open(
        &self,
        runtime: &ManagerRuntime,
        key: &HistoryRouteKey,
        method: &str,
    ) -> Result<Box<dyn HistoryPort>, ErrorBody> {
        let started = std::time::Instant::now();
        let prepared = runtime
            .runner_head_port(
                &key.agent_id,
                "broca",
                &key.session,
                &key.project_root,
                &key.runner_module,
            )
            .await;
        history_timing(key, method, "port_prepare", started, prepared.is_ok());
        let (port, _) = prepared?;
        let started = std::time::Instant::now();
        let opened = port.open(method).await;
        history_timing(key, method, "route_open", started, opened.is_ok());
        let (handle, options) = opened?;
        Ok(Box::new(history_port::OpenHistoryPort {
            consumer: port.consumer,
            handle,
            options,
        }))
    }
}

fn history_timing(
    key: &HistoryRouteKey,
    method: &str,
    phase: &str,
    started: std::time::Instant,
    ok: bool,
) {
    tracing::debug!(agent_id = %key.agent_id, session = %key.session, method, phase,
        elapsed_ms = started.elapsed().as_millis() as u64, ok, "runner head history phase");
}

/// How long core keeps retrying the adoption of an attached session.
const ATTACH_ADOPT_WINDOW: Duration = Duration::from_secs(120);
/// The refusals the adoption of an attached session retries. The runner
/// holds the session's admission gate from the attach until the plan is
/// applied, and `session.adopt` waits on that gate, so an adopt never finds
/// the plan half-applied; only a failed transport (`runner_head_not_sent`) is
/// worth another try. Every runner refusal is final, `plan_drift` included.
const ATTACH_ADOPT_NOT_READY: &[&str] = &["runner_head_not_sent"];

/// Calls to the head's runner on a route opened under the head's scope.
pub(crate) struct SubcRunnerHeadPort {
    switching: bool,
    manager: ManagerRuntime,
    read_access: std::sync::Arc<RunnerHeadReadAccess>,
    consumer: Arc<CatalogConsumer>,
    /// The cache entry `consumer` came from, so a transport failure can stop
    /// it being handed out. `None` for a connection of the port's own.
    cached: Option<(
        RunnerHeadPortKey,
        Arc<RunnerHeadConnection<CatalogConsumer>>,
    )>,
    module: String,
    identity: BindIdentity,
    selector: ScopeSelector,
    refresh_relaunch: bool,
    plan_notes: bool,
    capabilities: Option<Vec<String>>,
    /// The members of the runner's `role.describe` answer that declare service
    /// tiers; null until it is described.
    service_tiers: Value,
    text_port: crate::fetch_plan::production::SubcPreflightPort,
    head_scope: HeadScope,
    root: std::path::PathBuf,
}

impl SubcRunnerHeadPort {
    /// Read capabilities on the same scoped route used for the head's sends
    /// and plan composition. A shared connection answers from its describe
    /// cache while that is fresh.
    async fn describe(&mut self) -> Result<Value, ErrorBody> {
        let cached = self
            .cached
            .as_ref()
            .and_then(|(_, connection)| connection.cached_describe());
        let describe = match cached {
            Some(describe) => describe,
            None => {
                let describe = self.call(OP_ROLE_DESCRIBE, json!({})).await?;
                if let Some((_, connection)) = &self.cached {
                    connection.remember_describe(&describe);
                }
                describe
            }
        };
        self.refresh_relaunch = declares_group(
            &describe,
            cortexkit_role_llm_runner::capabilities::REFRESH_RELAUNCH,
        );
        self.plan_notes = declares_group(
            &describe,
            cortexkit_role_llm_runner::capabilities::PLAN_NOTES,
        );
        self.capabilities = describe
            .get("capabilities")
            .and_then(Value::as_array)
            .map(|groups| {
                let mut groups: Vec<String> = groups
                    .iter()
                    .filter_map(|group| group.as_str().map(str::to_owned))
                    .collect();
                groups.sort();
                groups.dedup();
                groups
            });
        self.service_tiers = json!({
            "service_tiers": describe["service_tiers"],
            "service_tiers_by_provider": describe["service_tiers_by_provider"],
        });
        Ok(describe)
    }

    /// Drop the shared connection's cached describe answer, so the next
    /// [`Self::describe`] asks the runner. Answers whether there was a shared
    /// connection to drop it from.
    fn forget_cached_describe(&self) -> bool {
        let Some((_, connection)) = &self.cached else {
            return false;
        };
        connection.forget_describe();
        true
    }
}

pub fn classify_start_call_error(
    method: &str,
    error: CallError,
) -> crate::runner_head::StartFailure {
    crate::runner_head::StartFailure {
        host_start_refused: method == crate::runner_head::OP_HOST_START
            && matches!(&error, CallError::Module(_)),
        error: call_error(method, error),
    }
}

impl SubcRunnerHeadPort {
    async fn subscribe(
        self,
        from: Value,
    ) -> Result<crate::llm_runner_consumer::DrainedSubscription, ErrorBody> {
        let method = cortexkit_role_llm_runner::ops::SESSION_SUBSCRIBE;
        let (handle, _) = self.open(method).await?;
        let body = serde_json::to_vec(&json!({"method": method, "params": {"from": from}}))
            .map_err(|error| refuse("runner_head_not_sent", error.to_string()))?;
        let subscription = self
            .consumer
            .subscribe_route(&handle, body, Default::default())
            .await
            .map_err(|error| call_error(method, error))?;
        Ok(crate::llm_runner_consumer::DrainedSubscription::spawn(
            subscription,
            None,
            self.identity.session.clone(),
        )
        .with_consumer(self.consumer))
    }
}

#[async_trait]
impl RunnerHeadPort for SubcRunnerHeadPort {
    fn session_identity(&self) -> Option<(&str, &str)> {
        Some((&self.identity.harness, &self.identity.session))
    }

    fn plan_accepted(&self) {
        self.read_access.plan_accepted();
    }

    fn declares_plan_notes(&self) -> bool {
        self.plan_notes
    }

    fn declares_refresh_relaunch(&self) -> bool {
        self.refresh_relaunch
    }

    fn declared_capabilities(&self) -> Option<Vec<String>> {
        self.capabilities.clone()
    }

    fn declared_service_tiers(&self, provider: &str) -> Option<Value> {
        crate::runner_head::declared_service_tiers(&self.service_tiers, provider)
    }

    async fn recompose_plan(
        &self,
        binding: &prefrontal_core_store::runner_head::RunnerHeadBinding,
        refused_plan: &Value,
        refresh: bool,
    ) -> Result<Option<crate::fetch_plan::plan::FetchPlan>, ErrorBody> {
        let mut requested = binding.clone();
        requested.plan = refused_plan.clone();
        let model = crate::runner_head::binding_model(&requested)?;
        let describe =
            check_runner_head_describe(&self.module, self.call(OP_ROLE_DESCRIBE, json!({})).await)?;
        let probe = self
            .manager
            .store
            .runner_head_is_probe(&binding.agent_id)
            .map_err(|error| refuse("runner_head_store", error.to_string()))?;
        let wait = if refresh {
            ProviderWait::Never
        } else if binding.is_pending_broca_start() && !probe {
            // The first message still starts the session.
            ProviderWait::NeededOnly
        } else {
            ProviderWait::All
        };
        self.manager
            .compose_runner_head_plan_mode(
                &self.root,
                &self.module,
                &model,
                runner_capabilities(&describe),
                self.head_scope.clone(),
                !refresh || !refused_plan["compaction_item"].is_null(),
                &describe,
                probe,
                wait,
            )
            .await
            .map(Some)
    }

    async fn fetch_system_text(
        &self,
        item: &Value,
        plan: &Value,
        digest_only: bool,
    ) -> Result<Value, ErrorBody> {
        let capabilities = json!(self.capabilities);
        fetch_system_text_from(
            &self.text_port,
            &self.root,
            &self.head_scope,
            item,
            plan,
            digest_only,
            |request| {
                self.manager.runner_head_core_catalog(
                    &self.head_scope,
                    &self.root,
                    request,
                    &capabilities,
                )
            },
        )
        .await
    }

    async fn call(&self, method: &str, params: Value) -> Result<Value, ErrorBody> {
        match self.call_classified(method, params).await {
            Ok(reply) => Ok(reply),
            Err(failure) if method == "session.refresh" => {
                Err(classify_refresh_refusal(failure.error, async {
                    crate::catalog_follower::read_daemon_catalog_modules_once(
                        self.manager.connection_file(),
                    )
                    .await
                    .ok()
                })
                .await)
            }
            Err(failure) => Err(failure.error),
        }
    }

    async fn host_start(&self, params: Value) -> Result<Value, crate::runner_head::StartFailure> {
        self.call_classified(crate::runner_head::OP_HOST_START, params)
            .await
    }
}

pub(crate) struct HeadAttestationPort {
    runner: SubcRunnerHeadPort,
    description: Value,
    plan: Value,
    serializer_profile: Option<&'static str>,
}

impl HeadAttestationPort {
    pub(crate) async fn history_head(
        &self,
    ) -> Result<cortexkit_role_llm_runner::read::HeadMeta, ErrorBody> {
        let value = crate::bus::broca_run_events::read_as(
            "say_reply_history",
            self.runner
                .call(cortexkit_role_llm_runner::ops::SESSION_HEAD, json!({})),
        )
        .await?;
        serde_json::from_value(value).map_err(|_| {
            ErrorBody::new(
                "runner_head_reply_invalid",
                "The runner's session.head reply couldn't be read.",
            )
        })
    }
}

#[async_trait]
impl crate::attestation::TagReadPort for HeadAttestationPort {
    fn description(&self) -> &Value {
        &self.description
    }

    fn plan(&self) -> &Value {
        &self.plan
    }

    fn serializer_profile(&self) -> Option<&str> {
        self.serializer_profile
    }

    async fn read_tag(
        &self,
        request: crate::attestation::TagReadRequest,
    ) -> Result<crate::attestation::TagReadReply, ErrorBody> {
        let value = crate::bus::broca_run_events::read_as(
            "head_attestation",
            self.runner.call(
                "session.read",
                serde_json::to_value(request).expect("tag request serializes"),
            ),
        )
        .await?;
        crate::attestation::decode_tag_read(value)
            .map_err(|_| crate::attestation::refusal("attest_runner_reply_invalid"))
    }
}

pub async fn fetch_system_text_from<F, Fut>(
    port: &dyn crate::fetch_plan::preflight::PreflightPort,
    root: &Path,
    head_scope: &HeadScope,
    item: &Value,
    plan: &Value,
    digest_only: bool,
    core_catalog: F,
) -> Result<Value, ErrorBody>
where
    F: FnOnce(Value) -> Fut,
    Fut: std::future::Future<Output = Result<Value, ErrorBody>>,
{
    let provider = item["provider"].as_str().unwrap_or_default();
    let tool = plan["tool_items"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|tool| tool["provider"] == item["provider"]);
    let mut request = json!({"params":tool.map_or(json!({}), |tool| tool["params"].clone()), "system_text":{"params":item["params"]}, "composition":plan["composition"]});
    if let Some(preset) = item.get("preset") {
        request["system_text"]["preset"] = preset.clone();
    }
    if let Some(preset) = tool.and_then(|tool| tool.get("preset")) {
        request["preset"] = preset.clone();
    }
    if digest_only {
        request["digest_only"] = json!(true);
    }
    // The composer already gated this frozen member by the provider's manifest.
    if let Some(facts) = item.get("facts") {
        request["facts"] = facts.clone();
    }
    if prefrontal_core::is_self(&provider) {
        return core_catalog(request).await;
    }
    let reply = port
        .scoped_catalog(provider, root, request, head_scope)
        .await
        .map_err(|error| {
            use crate::fetch_plan::preflight::PreflightError;
            match error {
                PreflightError::Refused { code, message, .. }
                | PreflightError::Transport { code, message, .. } => refuse(&code, message),
                PreflightError::PlanParamRefused {
                    message, detail, ..
                } => {
                    let mut error = refuse("plan_param_refused", message);
                    error.detail = Some(detail);
                    error
                }
                other => refuse(other.code(), other.to_string()),
            }
        })?;
    Ok(reply)
}

fn refuse(code: &str, message: impl Into<String>) -> ErrorBody {
    ErrorBody::new(code, message.into())
}

fn provider_confirms_preset_required(modules: &[Value], provider: &str) -> bool {
    // Non-running entries can omit declarations altogether. For older catalogs
    // without state, a present entry with no negative readiness signal suffices.
    modules.iter().any(|entry| {
        entry["module_id"] == provider
            && entry.get("state").is_none_or(|state| state == "running")
            && entry["ready"] != false
    }) && !crate::fetch_plan::plan::provides_system_text_default(modules, provider)
}

async fn classify_refresh_refusal(
    error: ErrorBody,
    catalog: impl std::future::Future<Output = Option<Vec<Value>>>,
) -> ErrorBody {
    use cortexkit_role_llm_runner::errors::SYSTEM_TEXT_PRESET_REQUIRED;

    let Some(provider) = error
        .detail
        .as_ref()
        .filter(|_| error.code == SYSTEM_TEXT_PRESET_REQUIRED)
        .and_then(|detail| detail["provider"].as_str())
    else {
        return error;
    };
    if catalog
        .await
        .is_some_and(|modules| provider_confirms_preset_required(&modules, provider))
    {
        return error;
    }
    // The refusal wrote nothing, and the runner may have read the catalog
    // during a restart. Don't make later compositions require a named preset.
    ErrorBody::new(
        "module_warming",
        format!("Could not confirm that system-text provider {provider} requires a preset; retrying the refresh can succeed once its declarations are current."),
    )
    .with_detail(json!({"provider": provider, "runner_code": SYSTEM_TEXT_PRESET_REQUIRED}))
}

pub async fn compose_head_spec<P: crate::fetch_plan::preflight::PreflightPort>(
    preflighter: &crate::fetch_plan::preflight::Preflighter<P>,
    modules: &[Value],
    root: &Path,
    runner_module: &str,
    model: &crate::runner_head::ModelRef,
    runner_capabilities: RunnerCapabilities,
    compaction: Option<HeadCompaction<'_>>,
    deadline: tokio::time::Instant,
) -> Result<crate::fetch_plan::plan::PlanSpec, ErrorBody> {
    let composed = crate::fetch_plan::production::compose_session_with_worker_params_until(
        runner_module,
        preflighter,
        modules,
        root,
        SessionKind::Head,
        head_persona_item(&model.plan_model()),
        runner_capabilities,
        false,
        None,
        false,
        compaction,
        deadline,
    )
    .await;
    preflighter.finish_head_plan(composed)
}

/// Make a Broca head's creating send an ordinary send. Broca's new storage
/// doesn't yet serve an ordered delivery list on the send that creates a head
/// (it refuses `not_served_on_new_storage`). A brand-new session is idle, so
/// an ordinary send starts its run at once and delivers the same way. Later
/// sends to the head keep the list. A `yield` only means something for a steer
/// inside the list, so it goes too. A reminder template has no text of its own
/// to fall back on, so a creating send that carries only a template is refused.
fn strip_ordered_delivery(object: &mut serde_json::Map<String, Value>) -> Result<(), ErrorBody> {
    use cortexkit_role_llm_runner::delivery_order::{FIELD, MEMBERS, TEMPLATE_FIELD};

    let has_prompt = object
        .get("prompt")
        .and_then(Value::as_str)
        .is_some_and(|prompt| !prompt.is_empty());
    if object.contains_key(TEMPLATE_FIELD) && !has_prompt {
        return Err(refuse(
            "runner_head_first_send_template",
            "A head's first message on Broca can't be a reminder template; it needs prompt text. Core sends it once the head has started.",
        ));
    }
    if object.get(FIELD).is_some_and(Value::is_array) {
        object.remove(FIELD);
    }
    for member in MEMBERS {
        object.remove(*member);
    }
    object.remove("yield");
    Ok(())
}

pub fn runner_capabilities(describe: &Value) -> RunnerCapabilities {
    use cortexkit_role_llm_runner::capabilities as groups;
    RunnerCapabilities {
        declares_user_commands: declares_group(describe, groups::USER_COMMANDS),
        // Composition resolves the separate compaction role from the daemon catalog.
        declares_compaction: false,
        declares_optional_tools: crate::fetch_plan::admission::describe_advertises_optional_tools(
            describe,
        ),
        declares_delivery_order: declares_group(describe, groups::DELIVERY_ORDER),
        declares_template_datetime: declares_group(describe, groups::TEMPLATE_DATETIME),
        declares_fork_answer: declares_group(describe, groups::FORK_ANSWER),
        declares_rich_ui_stamp: declares_group(describe, crate::fetch_plan::plan::RICH_UI_STAMP),
        declares_call_yield: declares_group(describe, "call_yield"),
        declares_notice_yield: declares_group(
            describe,
            cortexkit_role_llm_runner::capabilities::NOTICE_YIELD,
        ),
        declares_turn_end_word: declares_group(
            describe,
            cortexkit_role_llm_runner::capabilities::TURN_END_WORD,
        ),
        declares_reply_method: declares_group(
            describe,
            cortexkit_role_llm_runner::capabilities::REPLY_METHOD,
        ),
        declares_answer_check: declares_group(
            describe,
            cortexkit_role_llm_runner::capabilities::ANSWER_CHECK,
        ),
        declares_system_text_default:
            crate::fetch_plan::admission::describe_advertises_system_text_default(describe),
        declares_tool_upfront: crate::fetch_plan::admission::describe_advertises_tool_upfront(
            describe,
        ),
        declares_tool_routes: declares_group(describe, groups::TOOL_ROUTES),
        declares_app_readers: crate::fetch_plan::admission::describe_advertises_app_readers(
            describe,
        ),
        declares_pre_user_replace: declares_group(
            describe,
            crate::fetch_plan::module_hooks::PRE_USER_REPLACE,
        ),
        declares_hook_structured: declares_group(
            describe,
            crate::fetch_plan::module_hooks::HOOK_STRUCTURED,
        ),
        declares_sender_succession:
            crate::fetch_plan::admission::describe_advertises_sender_succession(describe),
        step_hooks: crate::fetch_plan::plan::StepHooks::from_describe(describe),
        ..Default::default()
    }
}

pub fn check_runner_head_describe(
    module: &str,
    reply: Result<Value, ErrorBody>,
) -> Result<Value, ErrorBody> {
    if module != "broca" {
        return reply;
    }
    let describe = reply.map_err(|_| {
        refuse(
            "runner_head_broca_describe_unavailable",
            "Broca didn't answer prefrontal's runner description request, so the head wasn't started. Retry once Broca is running.",
        )
    })?;
    serde_json::from_value::<cortexkit_role_llm_runner::describe::RoleDescribe>(describe.clone())
        .map_err(|_| {
        refuse(
            "runner_head_broca_describe_invalid",
            "Broca's runner description doesn't match the runner contract core reads, so the head wasn't started. Broca and core need matching runner contract versions.",
        )
    })?;
    // Core sends plans and model selection, refreshes providers, and observes
    // the head's transcript and live events on this same scoped runner route.
    let required = [
        "plans",
        "head_selection",
        "transcript_reads",
        "host_history",
        "history_display",
        "live_events",
        "run_ops",
        "session_change",
        "delivery_order",
        "sender_succession",
    ];
    if cortexkit_role_llm_runner::describe::check_describe(&describe).is_err()
        || required
            .iter()
            .any(|group| !declares_group(&describe, group))
    {
        return Err(refuse(
            "runner_head_broca_features_unadvertised",
            "This Broca build doesn't declare every runner feature a head needs (plans, head selection, transcript reads, live events, run operations and sender succession), so the head wasn't started. A newer Broca build must declare them.",
        ));
    }
    Ok(describe)
}

/// Broca moves import history and install the view before changing residence.
/// The plan is installed on the first send after start.
pub(crate) fn import_broca_head_plan(
    _port: &dyn RunnerHeadPort,
    _plan: &Value,
) -> Result<(), ErrorBody> {
    Err(refuse(
        "runner_head_broca_import_unavailable",
        "Adopt doesn't move a head onto Broca. Import its history with runner_head.import_history, install Magic Context's view with runner_head.install_view, flip its residence to Broca, then call runner_head.start; the head's first ordinary delivery carries core's plan.",
    ))
}

#[cfg(any(test, feature = "test-support"))]
pub fn check_contract_0085_describe(before: &Value, after: &Value) {
    assert_eq!(runner_capabilities(before), runner_capabilities(after));
    for group in before["capabilities"].as_array().unwrap() {
        let group = group.as_str().unwrap();
        assert_eq!(
            declares_group(before, group),
            declares_group(after, group),
            "{group}"
        );
    }
}

#[test]
fn runner_head_tool_upfront_requires_the_describe_group() {
    for (groups, expected) in [
        (json!(["plans"]), false),
        (json!(["plans", "tool_upfront"]), true),
    ] {
        let describe = json!({
            "majors": [{"version": "llm-runner/v1", "ops": ["session.baseline"]}],
            "capabilities": groups,
        });
        assert_eq!(
            runner_capabilities(&describe).declares_tool_upfront,
            expected
        );
    }
    assert!(!runner_capabilities(&json!({"capabilities": ["tool_upfront"]})).declares_tool_upfront);
}

/// What Third-Party Harnesses describes, before and since it can remind a model that ended its
/// turn without an answer to the person.
#[cfg(test)]
#[test]
fn a_harness_that_can_remind_a_silent_model_is_read_as_such() {
    for (recorded, reminds) in [
        (
            include_str!("../../../test-vectors/thalamus-sealed-history-describe-v5.5/with-sealed-history.json"),
            false,
        ),
        (
            include_str!("../../../test-vectors/thalamus-sealed-history-describe-v5.7/role-describe.json"),
            true,
        ),
        (include_str!("../../../test-vectors/thalamus-new-rules-describe-v3/antigravity.json"), true),
        (include_str!("../../../test-vectors/thalamus-new-rules-describe-v3/claude-code.json"), true),
        (include_str!("../../../test-vectors/thalamus-new-rules-describe-v3/opencode2.json"), true),
        (include_str!("../../../test-vectors/thalamus-new-rules-describe-v3/pi.json"), true),
    ] {
        let describe: Value = serde_json::from_str(recorded).unwrap();
        cortexkit_role_llm_runner::describe::check_describe(&describe).unwrap();
        assert_eq!(runner_capabilities(&describe).declares_answer_check, reminds);
    }
}

/// The harness and native session a head's residence names, when a runner can
/// host that session, including a history imported into Broca before adoption.
/// Movable harnesses record the session under `session` in the residence address.
pub fn movable_session(
    agent_id: &str,
    residence: &prefrontal_core_store::agent_registry::AgentResidence,
) -> Result<(&'static str, String), ErrorBody> {
    use prefrontal_core_store::agent_registry::ResidenceHarness;
    if !(matches!(
        residence.harness,
        ResidenceHarness::OpenCode | ResidenceHarness::Pi
    ) || crate::residence::is_runner_written_head_harness(residence.harness))
    {
        return Err(refuse(
            "runner_head_unsupported_harness",
            "This head's residence can't move onto a runner: only OpenCode, OpenCode 2, Claude Code, Pi and Broca sessions can.",
        ));
    }
    let session = serde_json::from_str::<Value>(&residence.address_json)
        .ok()
        .and_then(|address| address["session"].as_str().map(str::to_owned))
        .ok_or_else(|| {
            refuse(
                "runner_head_no_residence",
                format!("agent {agent_id}'s residence names no session"),
            )
        })?;
    Ok((residence.harness.as_str(), session))
}

#[cfg(test)]
mod movable_session_tests {
    use super::movable_session;
    use prefrontal_core_store::agent_registry::{AgentResidence, ResidenceHarness, ResidenceState};

    fn residence(harness: ResidenceHarness, address: &str) -> AgentResidence {
        AgentResidence {
            machine_id: "machine".into(),
            harness,
            address_json: address.into(),
            epoch: 1,
            state: ResidenceState::Live,
        }
    }

    #[test]
    fn opencode_and_pi_heads_move_with_their_own_harness_and_session() {
        let opencode = residence(
            ResidenceHarness::OpenCode,
            r#"{"server":"http://0.0.0.0:9999/","session":"ses_abc","version":1}"#,
        );
        assert_eq!(
            movable_session("agent", &opencode).unwrap(),
            ("opencode", "ses_abc".to_owned())
        );
        // The address shape a live Pi head records (route pi_plugin).
        let pi = residence(
            ResidenceHarness::Pi,
            r#"{"connection_epoch":21,"generation":80,"project_root":"/repo","route":"pi_plugin","session":"fa4e0000-0000-7000-8000-000000000016","v":1}"#,
        );
        assert_eq!(
            movable_session("agent", &pi).unwrap(),
            ("pi", "fa4e0000-0000-7000-8000-000000000016".to_owned())
        );
    }

    #[test]
    fn an_imported_broca_head_moves_on_its_existing_session() {
        let broca = residence(
            ResidenceHarness::Broca,
            r#"{"session":"alfonso:head:agent"}"#,
        );
        assert_eq!(
            movable_session("agent", &broca).unwrap(),
            ("broca", "alfonso:head:agent".to_owned())
        );
    }

    #[test]
    fn an_address_without_a_session_is_refused() {
        let sessionless = residence(ResidenceHarness::Pi, r#"{"route":"pi_plugin"}"#);
        assert_eq!(
            movable_session("agent", &sessionless).unwrap_err().code,
            "runner_head_no_residence"
        );
    }
}

/// Everything an adopt or a prepare composes the head plan from: the head's
/// scoped route to its runner, the runner's advertised capabilities, and the
/// move's resolved addresses.
pub struct RunnerHeadPlanTarget {
    /// The harness the head's residence names, hosted natively by its runner.
    pub harness: &'static str,
    pub native_session: String,
    pub root: PathBuf,
    pub port: Box<dyn RunnerHeadPort>,
    pub head_scope: HeadScope,
    pub describe: Value,
    pub runner_capabilities: RunnerCapabilities,
}

#[async_trait]
pub trait RunnerHeadStartBackend: Send + Sync {
    async fn target(&self, request: &AdoptRequest) -> Result<RunnerHeadPlanTarget, ErrorBody>;
    async fn compose(
        &self,
        request: &AdoptRequest,
        target: &RunnerHeadPlanTarget,
        compaction: bool,
    ) -> Result<crate::fetch_plan::plan::FetchPlan, ErrorBody>;
    /// Compose for a session that `runner_head.start` begins. It may go on
    /// without a silent provider that it doesn't need.
    async fn compose_start(
        &self,
        request: &AdoptRequest,
        target: &RunnerHeadPlanTarget,
        compaction: bool,
    ) -> Result<crate::fetch_plan::plan::FetchPlan, ErrorBody> {
        self.compose(request, target, compaction).await
    }
    async fn compose_refresh(
        &self,
        request: &AdoptRequest,
        target: &RunnerHeadPlanTarget,
        compaction: bool,
        _probe: bool,
    ) -> Result<crate::fetch_plan::plan::FetchPlan, ErrorBody> {
        self.compose(request, target, compaction).await
    }
    async fn compose_probe(
        &self,
        _request: &AdoptRequest,
        _target: &RunnerHeadPlanTarget,
        _compaction: bool,
    ) -> Result<crate::fetch_plan::plan::FetchPlan, ErrorBody> {
        Err(refuse(
            "probe_composition_unavailable",
            "This runner backend can't compose a read-only probe plan.",
        ))
    }
    async fn sync_binding(&self) -> Result<(), ErrorBody>;
    async fn register(&self, binding: &prefrontal_core_store::runner_head::RunnerHeadBinding);
}

#[async_trait]
impl RunnerHeadStartBackend for ManagerRuntime {
    async fn compose_start(
        &self,
        request: &AdoptRequest,
        target: &RunnerHeadPlanTarget,
        compaction: bool,
    ) -> Result<crate::fetch_plan::plan::FetchPlan, ErrorBody> {
        self.compose_runner_head_plan_mode(
            &target.root,
            &request.runner_module,
            &request.model,
            target.runner_capabilities,
            target.head_scope.clone(),
            compaction,
            &target.describe,
            false,
            ProviderWait::NeededOnly,
        )
        .await
    }
    async fn compose_refresh(
        &self,
        request: &AdoptRequest,
        target: &RunnerHeadPlanTarget,
        compaction: bool,
        probe: bool,
    ) -> Result<crate::fetch_plan::plan::FetchPlan, ErrorBody> {
        self.compose_runner_head_plan_mode(
            &target.root,
            &request.runner_module,
            &request.model,
            target.runner_capabilities,
            target.head_scope.clone(),
            compaction,
            &target.describe,
            probe,
            ProviderWait::Never,
        )
        .await
    }
    async fn compose_probe(
        &self,
        request: &AdoptRequest,
        target: &RunnerHeadPlanTarget,
        compaction: bool,
    ) -> Result<crate::fetch_plan::plan::FetchPlan, ErrorBody> {
        self.compose_runner_head_plan_mode(
            &target.root,
            &request.runner_module,
            &request.model,
            target.runner_capabilities,
            target.head_scope.clone(),
            compaction,
            &target.describe,
            true,
            ProviderWait::All,
        )
        .await
    }
    async fn target(&self, request: &AdoptRequest) -> Result<RunnerHeadPlanTarget, ErrorBody> {
        self.runner_head_plan_target(request).await
    }
    async fn compose(
        &self,
        request: &AdoptRequest,
        target: &RunnerHeadPlanTarget,
        compaction: bool,
    ) -> Result<crate::fetch_plan::plan::FetchPlan, ErrorBody> {
        self.compose_runner_head_plan(
            &target.root,
            &request.runner_module,
            &request.model,
            target.runner_capabilities,
            target.head_scope.clone(),
            compaction,
            &target.describe,
        )
        .await
    }
    async fn sync_binding(&self) -> Result<(), ErrorBody> {
        crate::scope_owner::wait_next_sync_pass(crate::scope_owner::SCOPE_SYNC_WAIT)
            .await
            .map_err(|error| refuse(crate::scope_owner::SEND_SCOPE_NOT_SYNCED, error.to_string()))
    }
    async fn register(&self, binding: &prefrontal_core_store::runner_head::RunnerHeadBinding) {
        crate::entorhinal_sessions::register_runner_head(
            &self.store,
            &self.session_service(),
            binding,
        )
        .await;
    }
}

impl ManagerRuntime {
    pub fn runner_head_locate(&self, params: Value) -> Result<Value, ErrorBody> {
        #[derive(serde::Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Request {
            agent_id: String,
        }
        let request: Request = serde_json::from_value(params).map_err(|_| {
            refuse(
                "invalid_params",
                "runner_head.locate takes exactly one parameter, agent_id: the agent whose head session to find.",
            )
        })?;
        use prefrontal_core_store::runner_head::RunnerHeadLookup;
        match self
            .store
            .locate_runner_head(&request.agent_id)
            .map_err(|_| {
                refuse(
                    "runner_head_store",
                    "Core couldn't read this head's location from its store. Try again shortly.",
                )
            })? {
            RunnerHeadLookup::Located(location) => serde_json::to_value(location).map_err(|_| {
                refuse(
                    "runner_head_store",
                    "Core couldn't encode this head's location. This is a defect in core, so retrying won't help.",
                )
            }),
            RunnerHeadLookup::NoHead => Err(refuse(
                "no_head",
                "This agent has no live head: it doesn't exist, it has ended, or it isn't a head.",
            )),
            RunnerHeadLookup::NotOnRunner => Err(refuse(
                "not_on_runner",
                "This head has no runner session to send to yet: it's moving, or its new session hasn't started. Try again after it has moved or started.",
            )),
        }
    }

    pub fn runner_head_status(&self, params: Value) -> Result<Value, ErrorBody> {
        crate::runner_head_refresh::status(&self.store, params, crate::clock::now_ms())
    }

    pub async fn runner_head_refresh(&self, params: Value) -> Result<Value, ErrorBody> {
        use crate::runner_head_refresh::{head_lock, Policy, RefreshRequest};

        let request: RefreshRequest = serde_json::from_value(params)
            .map_err(|error| refuse("invalid_params", error.to_string()))?;
        let policy = request.policy.unwrap_or(Policy::Immediately);
        let outcome = if let Some(provider) = &request.refetch {
            if policy != Policy::Immediately || request.flush || request.enroll_compaction {
                return Err(refuse(
                    "invalid_params",
                    "refetch needs policy immediately (or no policy), and can't be combined with flush or enroll_compaction.",
                ));
            }
            self.cue_head_tool_refetch(&request.agent_id, provider)
                .await?
        } else {
            let _guard = head_lock(&request.agent_id).await;
            self.refresh_runner_head(
                &request.agent_id,
                Some(policy),
                request.flush,
                request.enroll_compaction,
            )
            .await?
        };
        Ok(json!({"agent_id":request.agent_id, "refresh":outcome.status}))
    }

    pub async fn runner_head_refresh_chat(
        &self,
        agent_id: &str,
        gateway: &str,
    ) -> Result<Value, ErrorBody> {
        // A catalog can add or remove a tool from the plan, not just change
        // a tool already in it. Recompose under the head's own scope.
        tracing::debug!(
            agent_id,
            gateway,
            "recomposing a head plan for its chat gateway"
        );
        self.runner_head_refresh_chat_using(agent_id, self).await
    }

    async fn runner_head_refresh_chat_using(
        &self,
        agent_id: &str,
        backend: &dyn RunnerHeadStartBackend,
    ) -> Result<Value, ErrorBody> {
        let _guard = crate::runner_head_refresh::head_lock(agent_id).await;
        let outcome = self
            .refresh_runner_head_using(
                agent_id,
                None,
                false,
                false,
                refresh::RefreshMode::FreePoints,
                backend,
            )
            .await?;
        Ok(json!({"agent_id":agent_id,"refresh":outcome.status}))
    }

    pub async fn runner_head_pending_changes(
        &self,
        params: Value,
        operator: bool,
    ) -> Result<Value, ErrorBody> {
        if !operator {
            return Err(refuse(
                "operator_required",
                "Only the operator can read a head's pending plan changes.",
            ));
        }
        #[derive(serde::Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Request {
            agent_id: String,
        }
        let request: Request = serde_json::from_value(params).map_err(|_| {
            refuse(
                "invalid_params",
                "Send a nonblank agent_id and no other fields.",
            )
        })?;
        if request.agent_id.trim().is_empty() {
            return Err(refuse(
                "invalid_params",
                "Send a nonblank agent_id and no other fields.",
            ));
        }
        let _guard = crate::runner_head_refresh::head_lock(&request.agent_id).await;
        let binding = self.plan_control_binding(&request.agent_id, PlanControl::InspectOrFlush)?;
        crate::runner_head_refresh::pending_changes_with_wait(
            &self.store,
            &binding,
            self.head_plan_wait(),
        )
        .await
    }

    pub async fn runner_head_set_model(
        &self,
        params: Value,
        operator: bool,
    ) -> Result<Value, ErrorBody> {
        self.runner_head_set_model_using(params, operator, self)
            .await
    }

    pub async fn runner_head_set_model_using(
        &self,
        mut params: Value,
        operator: bool,
        backend: &dyn RunnerHeadStartBackend,
    ) -> Result<Value, ErrorBody> {
        use crate::runner_head::model_moment::{self, ModelMoment};
        use crate::runner_head_refresh::{refresh_chosen_model, ChosenModelPlan};
        use cortexkit_role_llm_runner::capabilities;
        if !operator {
            return Err(refuse(
                "operator_required",
                "Only the operator can change a head's model, from the Alfonso apps.",
            ));
        }
        #[derive(serde::Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Request {
            agent_id: String,
            model: crate::runner_head::ModelRef,
        }
        let invalid_moment = || {
            refuse("invalid_params", "Send agent_id and model: {provider, model, variant?, service_tier?}, and optionally model_from (next_step or next_run) and a non-empty model_basis only with next_step. service_tier is standard, fast or ultrafast.")
        };
        let moment = ModelMoment::take(&mut params).map_err(|_| invalid_moment())?;
        let request: Request = serde_json::from_value(params).map_err(|_| {
            if moment.is_some() {
                invalid_moment()
            } else {
                model_change_costs::invalid_params()
            }
        })?;
        if request.agent_id.trim().is_empty() || !request.model.is_valid() {
            return Err(if moment.is_some() {
                invalid_moment()
            } else {
                model_change_costs::blank_model()
            });
        }
        let _guard = crate::runner_head_refresh::head_lock(&request.agent_id).await;
        self.refuse_change_of_moving_runner_head(&request.agent_id)?;
        let binding = self.plan_control_binding(&request.agent_id, PlanControl::SetModel)?;
        let adopt = AdoptRequest {
            agent_id: request.agent_id.clone(),
            runner_module: binding.runner_module.clone(),
            project_root: binding.project_root.clone(),
            model: request.model.clone(),
        };
        let target = backend.target(&adopt).await?;
        model_change_costs::check_target(&binding, &target)?;
        if !declares_group(&target.describe, capabilities::HEAD_SELECTION) {
            return Err(refuse(
                "runner_head_head_selection_unadvertised",
                "This head's runner doesn't support choosing the head's model and tier.",
            ));
        }
        if !declares_group(&target.describe, capabilities::SESSION_CHANGE) {
            return Err(refuse(
                "runner_head_session_change_unadvertised",
                "This head's runner can't change a running session's plan, so its model can't be changed until it starts a new session.",
            ));
        }
        let binding = self
            .reconcile_runner_head_selection(binding, target.port.as_ref())
            .await?;
        let model = request.model.selection();
        let previous = crate::runner_head::binding_model(&binding)?;
        let send_moment = if moment.is_some()
            && declares_group(&target.describe, model_moment::GROUP)
            && target
                .port
                .call(model_moment::BASELINE, json!({}))
                .await
                .as_ref()
                .is_ok_and(model_moment::session_supports)
        {
            moment.as_ref()
        } else {
            None
        };
        let same_model = previous.selection() == model;
        if same_model && send_moment.is_none() {
            let mut reply = json!({"agent_id":request.agent_id, "model":model, "changed":false, "refresh":null});
            if moment.is_some() {
                model_moment::write_reply(&mut reply, None);
            }
            return Ok(reply);
        }
        let newest_before = self
            .store
            .typed_runner_head(&request.agent_id)
            .ok()
            .flatten()
            .map(|head| head.generation);
        let outcome = if previous.provider == request.model.provider
            && previous.model == request.model.model
        {
            // Reasoning effort and service tier cannot change the tool catalog.
            // Reuse the accepted items instead of repeating scoped authorization
            // preflights, and update only the runner and persona selections.
            let mut plan = binding.plan.clone();
            if !same_model {
                plan["model"] = model;
                for item in plan["system_text_items"].as_array_mut().into_iter().flatten() {
                    if item["provider"].as_str().is_some_and(prefrontal_core::is_self) {
                        if let Some(params) = item.get_mut("params").and_then(Value::as_object_mut) {
                            params.insert("model".into(), request.model.plan_model().to_value());
                        }
                    }
                }
            }
            refresh_chosen_model(
                &self.store, &binding, target.port.as_ref(), ChosenModelPlan::Existing(&plan),
                send_moment, crate::clock::now_ms(),
            ).await
        } else {
            let plan = backend
                .compose(&adopt, &target, !binding.plan["compaction_item"].is_null())
                .await?;
            refresh_chosen_model(
                &self.store, &binding, target.port.as_ref(), ChosenModelPlan::Composed(&plan),
                send_moment, crate::clock::now_ms(),
            ).await
        }
            .map_err(|mut error| {
                // Keep the runner's code and detail. Only a definite refusal lets the
                // message promise that the model is unchanged: after a lost reply the
                // runner may already use the new one.
                let may_have_arrived = crate::runner_head_refresh::change_may_have_arrived(
                    &self.store, &request.agent_id, newest_before,
                );
                error.message = match error.detail.as_ref().and_then(|detail| detail["reason"].as_str()) {
                    _ if may_have_arrived => format!("It isn't known yet whether the change arrived ({}). The Fonso may already use the new model. Look at it again in a minute before you try once more.", error.code),
                    Some("unsupported_model") => "The program that this Fonso runs in can't use this model, so the Fonso keeps its current one.".into(),
                    Some("unsupported_tier") => "The program that this Fonso runs in can't use this model at this service tier, so the Fonso keeps its current model and tier.".into(),
                    _ => format!("The change wasn't accepted ({}), so the Fonso keeps its current model. Try again.", error.code),
                };
                error
            })?;
        let accepted = self
            .store
            .runner_head_binding(&request.agent_id)
            .map_err(|_| {
                refuse(
                    "runner_head_store",
                    "The runner accepted the change, but core couldn't read the head's record afterwards. Read the head again to see its model.",
                )
            })?
            .ok_or_else(|| {
                refuse(
                    "runner_head_not_runner_head",
                    "The runner accepted the change, but the head's runner record was gone afterwards. Read the head again.",
                )
            })?;
        let model = crate::runner_head::binding_model(&accepted)?.selection();
        let changed = previous.selection() != model;
        // The apps get the refresh's outcome, not core's internal refresh
        // record: that record grows fields as refresh bookkeeping changes, and
        // a reply that echoed it would change with every such fix.
        let status = &outcome.status;
        let refresh = json!({
            "generation": status["generation"],
            "outcome": status["outcome"],
            "policy": status["policy"],
            "applies_from_next_run": status["reply"]["applies_from_next_run"],
        });
        let mut reply = json!({"agent_id":request.agent_id, "model":model, "changed":changed, "refresh":refresh});
        if moment.is_some() {
            let actual = send_moment.and_then(|_| model_moment::actual(&status["reply"]));
            model_moment::write_reply(&mut reply, actual);
        }
        Ok(reply)
    }

    /// Refuse a refresh of a head whose residence no longer names the session
    /// its binding was adopted on. This reads only the store, before any
    /// runner call, so a refresh that starts after an attach or a move took
    /// the head elsewhere is refused as moved instead of composing for the
    /// old session.
    fn check_binding_residence(
        &self,
        binding: &prefrontal_core_store::runner_head::RunnerHeadBinding,
    ) -> Result<(), ErrorBody> {
        let agent = self
            .store
            .get_agent_row(&binding.agent_id)
            .map_err(|error| refuse("runner_head_store", error.to_string()))?
            .ok_or_else(|| {
                refuse(
                    "runner_head_unknown_agent",
                    format!("no agent {}", binding.agent_id),
                )
            })?;
        let residence = agent.residence.as_ref().ok_or_else(|| {
            refuse(
                "runner_head_no_residence",
                format!("agent {} has no residence to move", binding.agent_id),
            )
        })?;
        let (_, session) = movable_session(&binding.agent_id, residence)?;
        if session != binding.native_session {
            return Err(refuse(
                "runner_head_scope_mismatch",
                "the head has moved since adoption",
            ));
        }
        Ok(())
    }

    async fn reconcile_runner_head_selection(
        &self,
        binding: prefrontal_core_store::runner_head::RunnerHeadBinding,
        port: &dyn RunnerHeadPort,
    ) -> Result<prefrontal_core_store::runner_head::RunnerHeadBinding, ErrorBody> {
        let head = self.store.typed_runner_head_for(&binding).map_err(|_| {
            refuse(
                "runner_head_store",
                "Core couldn't read the head's last plan update. Try again.",
            )
        })?;
        if head
            .and_then(|head| head.state.reservation)
            .is_some_and(|row| {
                row.outcome == prefrontal_core_store::runner_head_typed::Outcome::Unknown
            })
        {
            // Compose only after resolving the uncertain acceptance. Otherwise
            // a restart could send the old model back over an accepted switch.
            crate::runner_head_refresh::reconcile_status_only(
                &self.store,
                &binding,
                port,
                crate::clock::now_ms(),
            )
            .await?;
            self.recompose_if_refresh_given_up(&binding.agent_id);
            return self.store.runner_head_binding(&binding.agent_id)
                .map_err(|_| refuse("runner_head_store", "The runner accepted the change, but core couldn't read the head's record afterwards. Read the head again to see its model."))?
                .ok_or_else(|| refuse("runner_head_not_runner_head", "The head's runner record disappeared while core was checking its last plan update. Read the head again."));
        }
        Ok(binding)
    }

    pub async fn runner_head_start(&self, params: Value) -> Result<Value, ErrorBody> {
        self.runner_head_start_using(params, self).await
    }

    pub async fn runner_head_fresh_session(&self, params: Value) -> Result<Value, ErrorBody> {
        self.runner_head_fresh_session_using(params, self).await
    }

    pub async fn runner_head_import_history(&self, params: Value) -> Result<Value, ErrorBody> {
        self.runner_head_history_using(params, "session.import", None)
            .await
    }

    pub async fn runner_head_install_view(&self, params: Value) -> Result<Value, ErrorBody> {
        self.runner_head_history_using(params, "session.install_view", None)
            .await
    }

    /// Import and view installation reach the destination runner (its module,
    /// the project root and the session) on the head's existing core-owned scope. Neither operation moves the head or composes
    /// a plan: the operator flips residence only after both have succeeded.
    pub async fn runner_head_history_using(
        &self,
        params: Value,
        method: &str,
        port: Option<&dyn RunnerHeadPort>,
    ) -> Result<Value, ErrorBody> {
        #[derive(serde::Deserialize)]
        #[serde(deny_unknown_fields)]
        struct ImportRequest {
            agent_id: String,
            runner_module: String,
            project_root: String,
            session: String,
            import: Value,
        }
        #[derive(serde::Deserialize)]
        #[serde(deny_unknown_fields)]
        struct ViewRequest {
            agent_id: String,
            runner_module: String,
            project_root: String,
            session: String,
            view: Value,
        }
        let invalid = || {
            refuse("invalid_params", "Expected exactly agent_id, runner_module \"broca\", an absolute project_root that exists, a non-empty session, and the import (for runner_head.import_history) or view (for runner_head.install_view) to pass to Broca.")
        };
        let (agent_id, runner_module, project_root, session, body) = match method {
            "session.import" => {
                let request: ImportRequest =
                    serde_json::from_value(params).map_err(|_| invalid())?;
                (
                    request.agent_id,
                    request.runner_module,
                    request.project_root,
                    request.session,
                    request.import,
                )
            }
            "session.install_view" => {
                let request: ViewRequest = serde_json::from_value(params).map_err(|_| invalid())?;
                (
                    request.agent_id,
                    request.runner_module,
                    request.project_root,
                    request.session,
                    json!({"view": request.view}),
                )
            }
            _ => return Err(invalid()),
        };
        if agent_id.trim().is_empty() || runner_module != "broca" || session.trim().is_empty() {
            return Err(invalid());
        }
        let root = PathBuf::from(project_root);
        let key = HistoryRouteKey {
            agent_id: agent_id.clone(),
            session: session.clone(),
            runner_module: runner_module.clone(),
            project_root: root.clone(),
        };
        let started = std::time::Instant::now();
        let agent = self
            .store
            .get_agent_row(&agent_id)
            .map_err(|error| refuse("runner_head_store", error.to_string()))?
            .filter(|agent| agent.terminal.is_none())
            .ok_or_else(|| {
                refuse(
                    "runner_head_unknown_agent",
                    "No live agent has this agent_id, so there is no head to import history for.",
                )
            });
        history_timing(&key, method, "agent_lookup", started, agent.is_ok());
        let agent = agent?;
        if !agent.role.is_fonso() {
            return Err(refuse(
                "runner_head_not_head",
                "This agent isn't a head. History import and view installation move a head's session; workers never move.",
            ));
        }
        if !root.is_absolute() || !root.is_dir() {
            return Err(invalid());
        }
        // Resolve by the unchanged OpenCode session id, but bind the runner
        // route to Broca. The session's scope still belongs to the same head.
        let started = std::time::Instant::now();
        let scope = self
            .store
            .resolve_head_scope(&session)
            .map_err(|error| refuse(error.code(), error.message()));
        history_timing(&key, method, "scope_resolve", started, scope.is_ok());
        let scope = scope?;
        if scope.agent_id != agent_id {
            return Err(refuse(
                "runner_head_scope_mismatch",
                "This session belongs to a different head than agent_id. Pass the session of the head being moved.",
            ));
        }
        // An import can create the session even if its reply is lost. Never
        // treat a probe's import destination as a fresh session after dispatch.
        let _probe_import = if method == "session.import"
            && self
                .store
                .runner_head_is_probe(&agent_id)
                .map_err(|_| crate::scenario::refuse("scenario_store"))?
        {
            let guard = crate::runner_head_refresh::head_lock(&agent_id).await;
            self.check_probe_release(&self.scenario_probe(&agent_id)?, &session)?;
            self.store
                .clear_fresh_probe_session(&agent_id, &runner_module, "broca", &session)
                .map_err(|_| crate::scenario::refuse("scenario_store"))?;
            Some(guard)
        } else {
            None
        };
        let result = match port {
            Some(port) => {
                let started = std::time::Instant::now();
                let result = port.call(method, body).await;
                history_timing(&key, method, "broca_call", started, result.is_ok());
                result?
            }
            None => self.runner_head_history_cached(key, method, body).await?,
        };
        if !result.is_object() || (method == "session.import" && result.get("moves").is_none()) {
            return Err(refuse(
                "runner_head_reply_invalid",
                "Broca's reply wasn't a result object (an import reply also needs its moves member), so nothing is passed on. Check Broca's import contract version; nothing on core's side changed.",
            ));
        }
        Ok(result)
    }

    async fn runner_head_history_cached(
        &self,
        key: HistoryRouteKey,
        method: &str,
        body: Value,
    ) -> Result<Value, ErrorBody> {
        let started = std::time::Instant::now();
        let slot = self.runner_head_history_routes.slot(key.clone());
        let mut cached = slot.lock().await;
        history_timing(&key, method, "cache_wait", started, true);
        // A preceding page can hold this lock while the head moves. Resolve
        // again after waiting, just as a fresh scoped open would do.
        let started = std::time::Instant::now();
        let scope = self.store.resolve_head_scope(&key.session)
            .map_err(|error| refuse(error.code(), error.message()))
            .and_then(|scope| {
                if scope.agent_id == key.agent_id {
                    Ok(scope)
                } else {
                    Err(refuse("runner_head_scope_mismatch", "This session belongs to a different head than agent_id. Pass the session of the head being moved."))
                }
            });
        history_timing(&key, method, "scope_recheck", started, scope.is_ok());
        let scope = match scope {
            Ok(scope) => scope,
            Err(error) => {
                *cached = None;
                return Err(error);
            }
        };
        // Scope resolution and the head/root checks run before entering the
        // cache. Never reuse a transport if the resolved scope has changed.
        let reused = cached.as_ref().is_some_and(|port| {
            port.scope == scope && port.last_used.elapsed() < HISTORY_ROUTE_IDLE
        });
        if !reused {
            *cached = None;
        }
        tracing::debug!(agent_id = %key.agent_id, session = %key.session, method,
            reused, "runner head history route cache");
        let factory: &dyn HistoryPortFactory = &SubcHistoryPortFactory;
        #[cfg(any(test, feature = "test-support"))]
        let factory = self
            .runner_head_history_factory
            .as_deref()
            .unwrap_or(factory);
        for attempt in 0..2 {
            if cached.is_none() {
                *cached = Some(CachedHistoryPort {
                    scope: scope.clone(),
                    port: factory.open(self, &key, method).await?,
                    last_used: tokio::time::Instant::now(),
                });
            }
            let started = std::time::Instant::now();
            let result = cached
                .as_ref()
                .unwrap()
                .port
                .call(method, body.clone())
                .await;
            history_timing(&key, method, "broca_call", started, result.is_ok());
            match result {
                Ok(result) => {
                    cached.as_mut().unwrap().last_used = tokio::time::Instant::now();
                    return Ok(result);
                }
                Err(error) => {
                    *cached = None;
                    // A stale route may be reopened once for the exact same
                    // request. A runner's own refusal is never retried.
                    if reused
                        && attempt == 0
                        && matches!(
                            error,
                            CallError::RouteDead(_)
                                | CallError::StaleRouteHandle(_)
                                | CallError::NotSent(_)
                                | CallError::OutcomeUnknown(_)
                        )
                    {
                        continue;
                    }
                    return Err(call_error(method, error));
                }
            }
        }
        unreachable!("the second route attempt always returns")
    }

    pub async fn runner_head_start_using(
        &self,
        params: Value,
        backend: &dyn RunnerHeadStartBackend,
    ) -> Result<Value, ErrorBody> {
        self.runner_head_start_inner(params, backend, None).await
    }

    pub async fn runner_head_start_inner(
        &self,
        params: Value,
        backend: &dyn RunnerHeadStartBackend,
        hire_key: Option<&str>,
    ) -> Result<Value, ErrorBody> {
        use prefrontal_core_store::agent_registry::{
            is_thalamus_runner_head_harness, AgentResidence, AgentRole, ResidenceHarness,
            ResidenceState,
        };
        let request = decode_start_request(params)?;
        self.refuse_reserved_runner_head(&request.agent_id)?;
        let _guard = crate::runner_head_refresh::head_lock(&request.agent_id).await;
        crate::op_error::ManagerOpError::require_current_computer(&self.store)
            .map_err(|error| refuse(error.code, error.message))?;
        self.refuse_reserved_runner_head(&request.agent_id)?;
        if hire_key.is_none() {
            self.admit_fonso_start(&request.agent_id)?;
        }
        let agent = self
            .store
            .get_agent_row(&request.agent_id)
            .map_err(|error| refuse("runner_head_store", error.to_string()))?
            .filter(|agent| agent.terminal.is_none())
            .ok_or_else(|| {
                refuse(
                    "runner_head_unknown_agent",
                    "runner_head.start needs a live agent already registered; create it with agent.create first.",
                )
            })?;
        let placement_root = self
            .admit_head_start(&agent, request.project_root.as_deref(), hire_key)
            .await?;
        let canary = request.canary
            || self
                .store
                .runner_head_is_canary(&request.agent_id)
                .map_err(window_check::store_error)?;
        // A head's own row stores no workspace; its project's placement does.
        if (request.probe || canary)
            && self
                .store
                .agent_placement_workspace(&agent)
                .map_err(|error| refuse("runner_head_store", error.to_string()))?
                .is_none()
        {
            return Err(refuse(
                "probe_workspace_required",
                "A scenario probe needs its own scratch workspace.",
            ));
        }
        let probe = request.probe
            || canary
            || self
                .store
                .runner_head_is_probe(&request.agent_id)
                .map_err(|error| refuse("runner_head_store", error.to_string()))?;
        let stored = self
            .store
            .runner_head_binding(&request.agent_id)
            .map_err(|error| refuse("runner_head_store", error.to_string()))?;
        if request.probe
            && stored.is_some()
            && !self
                .store
                .runner_head_is_probe(&request.agent_id)
                .map_err(|error| refuse("runner_head_store", error.to_string()))?
        {
            return Err(refuse(
                "probe_binding_conflict",
                "This agent already runs as a normal head, so it can't become a probe.",
            ));
        }
        if let Some(binding) = stored.as_ref().filter(|binding| {
            agent.residence.as_ref().is_some_and(|residence| {
                residence.state == ResidenceState::Live
                    && residence.harness.as_str() == binding.harness
                    && serde_json::from_str::<Value>(&residence.address_json)
                        .ok()
                        .is_some_and(|address| {
                            address["session"].as_str() == Some(binding.native_session.as_str())
                        })
            })
        }) {
            if binding.adopted_at_ms.is_some()
                || (!binding.is_pending_broca_start()
                    && self
                        .store
                        .typed_runner_head_first_send(binding)
                        .map_err(|error| refuse("runner_head_store", error.to_string()))?
                        .is_some_and(|first| first.is_awaiting(binding)))
            {
                return Err(refuse(
                    "runner_head_already_bound",
                    "This head already runs on a runner session; runner_head.status shows it.",
                ));
            }
        }
        let stored = stored.filter(|binding| {
            binding.adopted_at_ms.is_none()
                && agent.residence.as_ref().is_some_and(|residence| {
                    residence.harness.as_str() == binding.harness
                        && serde_json::from_str::<Value>(&residence.address_json)
                            .ok()
                            .is_some_and(|address| {
                                address["session"].as_str() == Some(binding.native_session.as_str())
                            })
                })
        });
        let runner_module = request
            .runner_module
            .unwrap_or_else(|| "thalamus-harness".into());
        if stored
            .as_ref()
            .is_some_and(|binding| binding.is_pending_broca_start())
            && (request.harness.as_deref() != Some("broca") || runner_module != "broca")
        {
            return Err(refuse(
                "runner_head_start_conflict",
                "This head's start never reached its runner, so a new start may change its model or project root, but not its runner or harness.",
            ));
        }
        let harness = match request.harness.as_deref().unwrap_or("opencode2") {
            // A head reaches Antigravity only by a harness move for now, so a
            // new start there is refused as before.
            harness if is_thalamus_runner_head_harness(harness) && harness != "antigravity" => {
                ResidenceHarness::parse(harness)
                    .expect("runner head harness has a residence variant")
            }
            "broca" if runner_module == "broca" => ResidenceHarness::Broca,
            _ => {
                return Err(refuse(
                    "runner_head_unsupported_harness",
                    "runner_head.start supports harness opencode2 or claude-code on a Thalamus runner, or harness broca with runner_module broca.",
                ))
            }
        };
        let address = agent
            .residence
            .as_ref()
            .and_then(|residence| serde_json::from_str::<Value>(&residence.address_json).ok())
            .unwrap_or(Value::Null);
        let private_workspace = prefrontal_base::head_workspace::for_rootless_fonso(&self.store, &agent)
            .map_err(|error| {
                tracing::warn!(agent_id = %agent.agent_id, %error, "could not open private head workspace");
                refuse(ROOTLESS_WORKSPACE_UNAVAILABLE, "This Fonso's project has no folder, so it works in a private folder of its own, and that folder couldn't be made or opened. Try again. If it keeps failing, check the disk space and the permissions of CortexKit's data folder.")
            })?;
        if let (Some(private), Some(requested)) = (&private_workspace, &request.project_root) {
            if private.path != *requested {
                return Err(refuse("rootless_workspace_mismatch", "This Fonso's project has no folder, so it runs in its own private working folder. Leave project_root out, or pass that private folder."));
            }
        }
        let project_root = private_workspace.as_ref().map(|private| private.path.clone()).or(placement_root)
            .or(request.project_root)
            .or_else(|| stored.as_ref().map(|binding| binding.project_root.clone()))
            .or_else(|| address["project_root"].as_str().map(str::to_owned))
            .or_else(|| {
                self.store
                    .agent_placement_snapshot()
                    .ok()
                    .flatten()
                    .and_then(|snapshot| {
                        snapshot
                            .projects
                            .into_iter()
                            .find(|placement| {
                                Some(&placement.project_id) == agent.project_id.as_ref()
                            })
                            .and_then(|placement| placement.roots.into_iter().next())
                    })
            })
            .ok_or_else(|| {
                refuse(
                    "invalid_params",
                    "runner_head.start needs a project root: pass project_root, or register a root for the head's project.",
                )
            })?;
        let root = PathBuf::from(&project_root);
        if !root.is_absolute() || !root.is_dir() {
            return Err(refuse(
                "invalid_params",
                "project_root must be an absolute directory path.",
            ));
        }
        if agent.role != AgentRole::WorkspaceHead && private_workspace.is_none() {
            self.require_head_folder_approval(&project_root, agent.project_id.as_deref())
                .await?;
        }
        if canary {
            self.register_window_canary(&request.agent_id, &runner_module, harness.as_str())?;
        }
        if agent
            .residence
            .as_ref()
            .is_some_and(|residence| residence.state != ResidenceState::Live)
        {
            return Err(refuse(
                "runner_head_residence_busy",
                "This head's residence is being moved right now; retry once that move finishes.",
            ));
        }
        let reusable = agent
            .residence
            .as_ref()
            .filter(|residence| residence.harness == harness)
            .and_then(|_| address["session"].as_str())
            .filter(|session| {
                prefrontal_core_store::runner_head::runner_session_name_ok(harness, session)
            });
        let model = serde_json::to_value(&request.model).unwrap_or(Value::Null);
        let replacement = stored.as_ref().filter(|binding| {
            binding.harness != harness.as_str()
                || (Some(binding.native_session.as_str()) != reusable
                    || binding.runner_module != runner_module
                    || binding.project_root != project_root
                    || binding.model != model)
        });
        if let Some(previous) = replacement {
            if !previous.is_pending_broca_start() {
                return Err(refuse(
                    "runner_head_start_conflict",
                    "An earlier runner_head.start for this head is unfinished with different parameters; retry it with the same runner, harness, project root and model.",
                ));
            }
            if self
                .store
                .typed_runner_head_first_send(previous)
                .map_err(|error| refuse("runner_head_store", error.to_string()))?
                .is_some_and(|first| first.send_id.is_some())
            {
                return Err(send::first_send_pending());
            }
        }
        let session = match reusable {
            Some(session) => session.to_owned(),
            None => {
                let session = if harness == ResidenceHarness::Broca {
                    let departure = self
                        .store
                        .agent_move_last_departure(&request.agent_id)
                        .map_err(|error| refuse("runner_head_store", error.to_string()))?;
                    prefrontal_core_store::runner_head::RunnerHeadBinding::broca_start_session(
                        &request.agent_id,
                        departure.as_deref(),
                    )
                } else {
                    new_runner_session_id().map_err(|_| {
                    refuse(
                        "runner_head_session_id_unavailable",
                        "Core couldn't generate a session id from the system's random source; retry.",
                    )
                })?
                };
                let machine_id = self
                    .store
                    .ensure_local_machine_binding()
                    .map_err(|error| refuse("runner_head_store", error.to_string()))?
                    .machine_id;
                let destination = AgentResidence {
                    machine_id,
                    harness,
                    address_json: prefrontal_core::rfc8785::canonical_json(
                        &json!({"session": session, "project_root": project_root}),
                    )
                    .map_err(|error| refuse("runner_head_store", error.to_string()))?,
                    epoch: agent
                        .residence
                        .as_ref()
                        .map_or(0, |residence| residence.epoch + 1),
                    state: ResidenceState::Live,
                };
                let now = crate::clock::now_ms();
                let set = if probe {
                    self.store
                        .switch_probe_session(
                            &request.agent_id,
                            agent.residence.as_ref(),
                            &destination,
                            (&runner_module, &session, true),
                            None,
                            now,
                        )
                        .map_err(|_| crate::scenario::refuse("scenario_store"))?
                } else {
                    self.store.set_runner_head_residence(
                        &request.agent_id,
                        agent.residence.as_ref(),
                        &destination,
                        now,
                    )
                };
                set.map_err(|_| {
                        refuse(
                            "runner_head_residence_changed",
                            "This head's residence changed while it was starting; read the residence and retry.",
                        )
                    })?;
                session
            }
        };
        let resolved = AdoptRequest {
            agent_id: request.agent_id.clone(),
            runner_module: runner_module.clone(),
            project_root: project_root.clone(),
            model: request.model.clone(),
        };
        let target = backend.target(&resolved).await?;
        check_runner_head_describe(&runner_module, Ok(target.describe.clone()))?;
        if harness != ResidenceHarness::Broca
            && !serde_json::from_value::<cortexkit_role_llm_runner::describe::RoleDescribe>(
                target.describe.clone(),
            )
            .is_ok_and(|describe| {
                cortexkit_role_llm_runner::host_start::advertises_host_start(&describe)
            })
        {
            return Err(refuse(
                "runner_head_host_start_unadvertised",
                format!(
                    "runner {runner_module} doesn't list harness.host_start in its describe extensions, so core can't start a head on it"
                ),
            ));
        }
        if harness != ResidenceHarness::Broca
            && !declares_group(&target.describe, crate::runner_head::ADOPT_GROUP)
        {
            return Err(refuse(
                "runner_head_adopt_unadvertised",
                "The runner doesn't declare session adoption, so a head can't start on it.",
            ));
        }
        let scope = target.head_scope.clone();
        // A retry with the same runner, harness, session, root and model uses the saved plan.
        let replay = stored.is_some() && replacement.is_none();
        let mut binding = match stored.as_ref().filter(|_| replay) {
            Some(binding) => binding.clone(),
            None => {
                let mut binding = prefrontal_core_store::runner_head::RunnerHeadBinding {
                    agent_id: request.agent_id.clone(),
                    runner_module,
                    harness: harness.as_str().into(),
                    native_session: session.clone(),
                    project_root,
                    model,
                    plan: Value::Null,
                    plan_identity: String::new(),
                    host_started_at_ms: None,
                    adopted_at_ms: None,
                };
                if let Some(previous) = replacement {
                    // The replacement asks for compaction as every new start does.
                    let plan = if probe {
                        backend.compose_probe(&resolved, &target, true).await?
                    } else {
                        backend.compose_start(&resolved, &target, true).await?
                    };
                    binding.plan = plan.value;
                    binding.plan_identity = plan.identity;
                    let now = crate::clock::now_ms();
                    if !self
                        .store
                        .replace_typed_broca_head_start(
                            previous,
                            &binding,
                            agent.residence.as_ref().expect("matched residence"),
                            &plan.app_server_state,
                            now,
                            plan.catalog_guard.as_ref(),
                            plan.head_route_projection,
                            plan.left_out_providers,
                        )
                        .map_err(|error| refuse("runner_head_store", error.to_string()))?
                    {
                        return Err(refuse("runner_head_start_conflict",
                            "This head's pending start changed while prefrontal prepared the replacement, so nothing was replaced. Read the head's status, then start it again."));
                    }
                    binding
                } else {
                    self.admit_start_plan(backend, &resolved, &target, &binding, probe)
                        .await?
                }
            }
        };
        let fresh_probe = probe
            && self
                .store
                .is_fresh_probe_session(&binding)
                .map_err(|_| crate::scenario::refuse("scenario_store"))?;
        let now = crate::clock::now_ms();
        let hold = request
            .hold_notice_ms
            .map(|ms| {
                crate::runner_head::place_notice_hold_until(
                    &self.store,
                    &request.agent_id,
                    now.saturating_add(ms as i64),
                    now,
                )
            })
            .transpose()?
            .flatten();
        if harness == ResidenceHarness::Broca {
            self.bind_broca_head(&binding, &target, backend).await?;
            if replacement.is_some() {
                self.inbox.kick_runner_head_inbox(&request.agent_id);
            }
            return Ok(json!({"agent_id": request.agent_id, "session": session,
                "plan_identity": binding.plan_identity, "awaiting_first_send": true,
                "scope": {"scope_ref": scope.scope_ref, "scope_epoch": scope.scope_epoch}}));
        }
        let mut outcome = self
            .apply_runner_head_plan(
                &binding,
                target.port.as_ref(),
                &target.describe,
                &request.model,
                backend,
                fresh_probe,
            )
            .await;
        let mut can_discard = binding.host_started_at_ms.is_none();
        if let Err(failure) = &outcome {
            if replay && crate::runner_head::plan_stale(&failure.error) {
                can_discard &= failure.host_start_refused;
                let fresh = if probe {
                    backend.compose_probe(&resolved, &target, true).await?
                } else {
                    backend.compose_start(&resolved, &target, true).await?
                };
                if fresh.identity != binding.plan_identity {
                    binding = self
                        .record_recomposed_runner_head_plan(&binding, &fresh)
                        .await?;
                    outcome = self
                        .apply_runner_head_plan(
                            &binding,
                            target.port.as_ref(),
                            &target.describe,
                            &request.model,
                            backend,
                            fresh_probe,
                        )
                        .await;
                }
            }
        }
        let outcome = outcome.map_err(|failure| {
            // Host-start refusals create nothing. Keep the binding if an earlier
            // host start succeeded, this reply is uncertain, or plan drift says
            // the runner already has a session with a different plan.
            if can_discard
                && failure.host_start_refused
                && failure.error.code != cortexkit_role_llm_runner::errors::PLAN_DRIFT
            {
                if let Err(error) = self.store.discard_refused_runner_head_start(
                    &binding,
                    hold.map(|hold| hold.until_ms),
                    hold.and_then(|hold| hold.previous_until_ms),
                    crate::clock::now_ms(),
                ) {
                    // Preserve the runner's refusal even if cleanup fails;
                    // the saved binding still prevents a different start.
                    tracing::error!(agent_id = %binding.agent_id, %error,
                            "Could not discard a refused runner head start");
                }
            }
            failure.error
        })?;
        if outcome.adopt.is_some() {
            if let Some(hold) = hold {
                crate::runner_head::lift_notice_hold(
                    &self.store,
                    &request.agent_id,
                    hold,
                    crate::clock::now_ms(),
                )?;
            }
        }
        Ok(
            json!({"agent_id": request.agent_id, "session": session, "plan_identity": binding.plan_identity,
            "scope": {"scope_ref": scope.scope_ref, "scope_epoch": scope.scope_epoch}}),
        )
    }

    /// `runner_head.prepare`: compose the head's plan exactly as
    /// [`Self::runner_head_adopt`] would and record it for the offline export
    /// step, without sending anything. Returns the prepared file's path, the
    /// plan digest and the model the export must replay. With
    /// `hold_notices_minutes`, it also holds the head's notices for the move
    /// window; see [`crate::runner_head::NoticeHold`].
    pub async fn runner_head_prepare(&self, params: Value) -> Result<Value, ErrorBody> {
        let request = decode_prepare_request(params)?;
        self.refuse_reserved_runner_head(&request.agent_id)?;
        let _guard = crate::runner_head_refresh::head_lock(&request.agent_id).await;
        self.refuse_reserved_runner_head(&request.agent_id)?;
        let hold_minutes = request.hold_notices_minutes;
        let stored = self
            .store
            .runner_head_binding(&request.agent_id)
            .map_err(|error| refuse("runner_head_store", error.to_string()))?;
        let request = resolve_prepare_request(&request, stored.as_ref())?;
        if stored
            .as_ref()
            .is_some_and(|binding| binding.runner_module != request.runner_module)
        {
            self.revoke_head_reader_before_transition_locked(&request.agent_id)
                .await;
        }
        let data_dir = self.runner_head_data_dir()?;
        let target = self.runner_head_plan_target(&request).await?;
        let plan = self
            .compose_runner_head_plan(
                &target.root,
                &request.runner_module,
                &request.model,
                target.runner_capabilities,
                target.head_scope,
                true,
                &target.describe,
            )
            .await?;
        let now = crate::clock::now_ms();
        let binding = prefrontal_core_store::runner_head::RunnerHeadBinding {
            agent_id: request.agent_id.clone(),
            runner_module: request.runner_module.clone(),
            harness: target.harness.to_owned(),
            native_session: target.native_session.clone(),
            project_root: request.project_root.clone(),
            model: serde_json::to_value(&request.model).unwrap_or(Value::Null),
            plan: plan.value.clone(),
            plan_identity: plan.identity.clone(),
            host_started_at_ms: None,
            adopted_at_ms: None,
        };
        self.record_composed_runner_head_plan(
            &binding,
            &plan.app_server_state,
            &plan.tool_definitions,
            now,
            plan.catalog_guard.as_ref(),
            plan.head_route_projection,
            None,
        )
        .await?;
        // Hold only once the plan composed, so a refused prepare holds nothing.
        let notice_hold = match hold_minutes {
            Some(minutes) => {
                crate::runner_head::place_notice_hold(&self.store, &request.agent_id, minutes, now)?
            }
            None => None,
        };
        let prepared = PreparedRunnerHeadPlan {
            agent_id: request.agent_id.clone(),
            runner_module: request.runner_module.clone(),
            project_root: request.project_root.clone(),
            model: request.model.clone(),
            plan: plan.value.clone(),
            plan_identity: plan.identity.clone(),
            composition_digest: plan.composition_digest.clone(),
            prepared_at_ms: now,
            notice_hold,
        };
        let path = prepared_plan_path(&data_dir, &request.agent_id)?;
        write_prepared_plan(&path, &prepared)?;
        Ok(json!({
            "agent_id": request.agent_id,
            "path": path.to_string_lossy(),
            "plan_identity": plan.identity,
            "model": request.model,
            "notices_held_until_ms": notice_hold.map(|hold| hold.until_ms),
        }))
    }

    /// `runner_head.attach`: a runner reports a head session a person started
    /// in it. Core attaches that session to the project's registry head,
    /// composes the head's plan under the head's scope and returns it with the
    /// scope selector the runner fetches the plan's items under. After
    /// replying, core adopts the session with the same plan bytes.
    pub async fn runner_head_attach(
        self: &std::sync::Arc<Self>,
        runner_module: &str,
        params: Value,
    ) -> Result<Value, ErrorBody> {
        let request = crate::runner_head::decode_attach_request(runner_module, params)?;
        let root = std::fs::canonicalize(&request.project_root)
            .map_err(|error| refuse("invalid_params", format!("project_root: {error}")))?;
        let project_id = self
            .require_head_folder_approval(&request.project_root, None)
            .await?;
        let (agent_id, _guard) = self
            .claim_attached_head(runner_module, &request.session, &root, &project_id)
            .await?;

        // The residence commit refreshed the head's scope; wait for the daemon
        // to hold it before composing under it.
        let (mut port, head_scope) = self
            .runner_head_port(
                &agent_id,
                &request.harness,
                &request.session,
                &root,
                runner_module,
            )
            .await?;
        let describe = port.describe().await?;
        if !crate::fetch_plan::admission::describe_advertises_plans(&describe) {
            return Err(refuse(
                "runner_head_plans_unadvertised",
                format!("{runner_module} does not declare plans, so a head plan cannot be applied"),
            ));
        }
        // Core sends a head its inbox notices through the runner only once
        // the session is adopted, and never calls an op its runner does not
        // declare, so a runner without adopt can't host the head.
        if !declares_group(&describe, crate::runner_head::ADOPT_GROUP) {
            return Err(refuse(
                "runner_head_adopt_unadvertised",
                format!("{runner_module} does not declare adopt, so an attached session cannot become the head"),
            ));
        }
        let selector = crate::outbound_scope::core_scope_selector(
            &head_scope.scope_ref,
            head_scope.scope_epoch,
            &head_scope.attributes,
            runner_module,
        )
        .map_err(|error| error.error_body())?;
        let project_root = root.to_string_lossy().into_owned();
        let plan = self
            .compose_runner_head_plan(
                &root,
                runner_module,
                &request.model,
                runner_capabilities(&describe),
                head_scope,
                true,
                &describe,
            )
            .await?;
        let binding = prefrontal_core_store::runner_head::RunnerHeadBinding {
            agent_id: agent_id.clone(),
            runner_module: runner_module.to_owned(),
            harness: request.harness.clone(),
            native_session: request.session.clone(),
            project_root: project_root.clone(),
            model: serde_json::to_value(&request.model).unwrap_or(Value::Null),
            plan: plan.value.clone(),
            plan_identity: plan.identity.clone(),
            host_started_at_ms: None,
            adopted_at_ms: None,
        };
        self.record_composed_runner_head_plan(
            &binding,
            &plan.app_server_state,
            &plan.tool_definitions,
            crate::clock::now_ms(),
            plan.catalog_guard.as_ref(),
            plan.head_route_projection.clone(),
            None,
        )
        .await?;
        // The binding makes the runner a carrier of the head's scope, which its
        // item fetches need.
        crate::scope_owner::wait_next_sync_pass(crate::scope_owner::SCOPE_SYNC_WAIT)
            .await
            .map_err(|error| {
                refuse(crate::scope_owner::SEND_SCOPE_NOT_SYNCED, error.to_string())
            })?;
        let manager = std::sync::Arc::clone(self);
        tokio::spawn(async move {
            manager.adopt_attached_head(binding, port).await;
        });
        Ok(json!({
            "agent_id": agent_id,
            "plan": plan.value,
            "plan_identity": plan.identity,
            "scope": {"selector": selector, "workdir": project_root},
        }))
    }

    /// Record the runner's `session` as the residence of the project's registry
    /// head, under that head's refresh lock, and answer the head with the held
    /// lock. A head whose residence is another session is not taken over.
    ///
    /// The claim moves the head's residence, so a refresh of the same head
    /// must not be composing for the old session while it lands. The head is
    /// read first so its lock can be taken, and the claim then only attaches
    /// that same head: if the project's head changed in between, the store
    /// refuses the claim as a conflict.
    pub(crate) async fn claim_attached_head(
        &self,
        runner_module: &str,
        session: &str,
        root: &Path,
        project_id: &str,
    ) -> Result<(String, tokio::sync::OwnedMutexGuard<()>), ErrorBody> {
        use prefrontal_core_store::agent_registry::{
            AgentResidence, PiHeadClaim, PiRunnerAddress, ResidenceHarness, ResidenceState,
            PI_RUNNER_ROUTE,
        };
        let store_error = |error: prefrontal_core_store::agent_registry::AgentRegistryError| {
            refuse("runner_head_store", error.to_string())
        };
        let no_registry_head = || {
            refuse(
                "no_registry_head",
                format!("project {project_id} has no registry head to attach the session to"),
            )
        };
        let agent_id = self
            .store
            .pi_runner_head_agent_id(project_id)
            .map_err(store_error)?
            .ok_or_else(no_registry_head)?;
        self.refuse_reserved_runner_head(&agent_id)?;
        let guard = crate::runner_head_refresh::head_lock(&agent_id).await;
        self.refuse_reserved_runner_head(&agent_id)?;
        let machine = self
            .store
            .ensure_local_machine_binding()
            .map_err(store_error)?;
        let address = PiRunnerAddress {
            v: 1,
            route: PI_RUNNER_ROUTE.into(),
            session: session.to_owned(),
            // Keyed by session as well as runner: the store lets a residence
            // with the same registration id take the head over, and another
            // session of the same runner must conflict instead.
            registration_id: format!("runner:{runner_module}:{session}"),
            project_root: root.to_string_lossy().into_owned(),
            project_id: Some(project_id.to_owned()),
            connection_epoch: 1,
            generation: 1,
        };
        let address_json = prefrontal_core::rfc8785::canonical_json(
            &serde_json::to_value(address).expect("address serializes"),
        )
        .map_err(|error| refuse("runner_head_store", error.to_string()))?;
        let residence = AgentResidence {
            machine_id: machine.machine_id,
            harness: ResidenceHarness::Pi,
            address_json,
            epoch: 1,
            state: ResidenceState::Live,
        };
        let now = crate::clock::now_ms();
        match self
            .store
            .claim_pi_runner_residence_if_agent(project_id, &residence, None, now, Some(&agent_id))
            .map_err(store_error)?
        {
            PiHeadClaim::Attached { .. } => Ok((agent_id, guard)),
            PiHeadClaim::NoRegistryHead => Err(no_registry_head()),
            PiHeadClaim::Conflict { incumbent } => Err(refuse(
                "head_live_elsewhere",
                format!(
                    "the project's head resides at {incumbent}; move it explicitly before attaching another session"
                ),
            )),
        }
    }

    /// Adopt an attached session with the plan the attach returned. A failed
    /// transport is retried for up to [`ATTACH_ADOPT_WINDOW`]. A stale plan
    /// refusal ends those repeats and allows one newly composed attempt.
    async fn adopt_attached_head(
        &self,
        mut binding: prefrontal_core_store::runner_head::RunnerHeadBinding,
        port: SubcRunnerHeadPort,
    ) {
        let deadline = tokio::time::Instant::now() + ATTACH_ADOPT_WINDOW;
        let mut delay = Duration::from_millis(500);
        let reply = loop {
            let reply = port
                .call(
                    crate::runner_head::OP_SESSION_ADOPT,
                    crate::runner_head::adopt_request(&binding.plan, &binding.plan_identity),
                )
                .await;
            match &reply {
                Err(error)
                    if ATTACH_ADOPT_NOT_READY.contains(&error.code.as_str())
                        && tokio::time::Instant::now() + delay < deadline =>
                {
                    tokio::time::sleep(delay).await;
                    delay = (delay * 2).min(Duration::from_secs(15));
                }
                _ => break reply,
            }
        };
        let applied = async {
            let reply = match reply {
                Err(stale) if crate::runner_head::plan_stale(&stale) => {
                    let _guard = crate::runner_head_refresh::head_lock(&binding.agent_id).await;
                    let current = self
                        .store
                        .runner_head_binding(&binding.agent_id)
                        .map_err(|error| refuse("runner_head_store", error.to_string()))?;
                    if current.as_ref() != Some(&binding) {
                        return Err(stale);
                    }
                    let Some(fresh) = port.recompose_plan(&binding, &binding.plan, false).await?
                    else {
                        return Err(stale);
                    };
                    if fresh.identity == binding.plan_identity {
                        return Err(stale);
                    }
                    binding = self
                        .record_recomposed_runner_head_plan(&binding, &fresh)
                        .await?;
                    port.call(
                        crate::runner_head::OP_SESSION_ADOPT,
                        crate::runner_head::adopt_request(&binding.plan, &binding.plan_identity),
                    )
                    .await?
                }
                reply => reply?,
            };
            crate::runner_head::check_applied(
                crate::runner_head::OP_SESSION_ADOPT,
                &reply,
                &binding.plan_identity,
            )
        }
        .await;
        if let Err(error) = applied {
            tracing::warn!(agent_id = %binding.agent_id, runner = %binding.runner_module,
                session = %binding.native_session, code = %error.code, error = %error.message,
                "Attached runner head was not adopted");
            return;
        }
        let now = crate::clock::now_ms();
        let id = &binding.agent_id;
        let plan = &binding.plan_identity;
        let _ = self.store.mark_runner_head_host_started(id, plan, now);
        // The identity can become terminal while session.adopt is in flight.
        // Only an adoption the store still accepts may proceed to registration.
        if !matches!(self.store.mark_runner_head_adopted(id, plan, now), Ok(true)) {
            return;
        }
        port.plan_accepted();
        crate::entorhinal_sessions::register_runner_head(
            &self.store,
            &self.session_service(),
            &binding,
        )
        .await;
        tracing::info!(agent_id = %binding.agent_id, runner = %binding.runner_module,
            session = %binding.native_session, "Attached runner head adopted");
    }

    /// `runner_head.release`: lift the notice hold a prepare placed on a head
    /// whose move did not go ahead. The head's held notices then reach its
    /// current session again.
    pub fn runner_head_release(&self, params: Value) -> Result<Value, ErrorBody> {
        let request = crate::runner_head::decode_release_request(params)?;
        let data_dir = self.runner_head_data_dir()?;
        let hold = load_prepared_plan(&data_dir, &request.agent_id)?
            .and_then(|prepared| prepared.notice_hold);
        let outcome = match hold {
            Some(hold) => crate::runner_head::lift_notice_hold(
                &self.store,
                &request.agent_id,
                hold,
                crate::clock::now_ms(),
            )?,
            None => "none",
        };
        Ok(json!({"agent_id": request.agent_id, "hold": outcome}))
    }
    /// `runner_head.adopt`: move one head onto the runner that will host it.
    /// With a prepared plan on record, the freshly composed plan must match
    /// it item for item: the recorded bytes are sent, and any drift refuses
    /// with `plan_changed` instead of sending a plan the export never saw.
    /// Only a definite stale refusal from the runner permits recomposition
    /// after that check.
    pub async fn runner_head_adopt(&self, params: Value) -> Result<Value, ErrorBody> {
        self.runner_head_adopt_using(params, self).await
    }

    pub async fn runner_head_adopt_using(
        &self,
        params: Value,
        backend: &dyn RunnerHeadStartBackend,
    ) -> Result<Value, ErrorBody> {
        let request = decode_request(params)?;
        self.refuse_reserved_runner_head(&request.agent_id)?;
        let _guard = crate::runner_head_refresh::head_lock(&request.agent_id).await;
        self.refuse_reserved_runner_head(&request.agent_id)?;
        self.require_moved_head_folder_approval(&request).await?;
        let probe = self
            .store
            .runner_head_is_probe(&request.agent_id)
            .map_err(|error| refuse("runner_head_store", error.to_string()))?;
        let target = backend.target(&request).await?;
        check_runner_head_describe(&request.runner_module, Ok(target.describe.clone()))?;
        let broca_probe = probe
            && request.runner_module == crate::session_ref::BROCA_RUNNER
            && target.harness == "broca";
        if broca_probe {
            self.check_broca_probe_session(&request.agent_id, &target.native_session)?;
        }
        if self
            .store
            .runner_head_binding(&request.agent_id)
            .ok()
            .flatten()
            .is_some_and(|binding| {
                binding.runner_module != request.runner_module
                    || binding.native_session != target.native_session
            })
        {
            self.revoke_head_reader_before_transition_locked(&request.agent_id)
                .await;
        }
        let harness = target.harness;
        let native_session = target.native_session.clone();
        // A prepared plan is the export's contract: re-preflight the providers
        // (the head cache is per composition, so this sees current catalogs)
        // and send the recorded bytes only when they still compose. Without
        // a prepared plan, adopt behaves as before.
        let data_dir = self.runner_head_data_dir()?;
        let prepared = if broca_probe {
            // A probe reset composes its own selection, not an exported head's plan.
            None
        } else {
            load_prepared_plan(&data_dir, &request.agent_id)?
        };
        let (
            plan_value,
            plan_identity,
            plan_model,
            mut tool_names,
            app_server_state,
            tool_definitions,
            catalog_guard,
            head_route_projection,
        ) = match &prepared {
            Some(prepared) => {
                let fresh = if probe {
                    backend.compose_probe(&request, &target, true).await?
                } else {
                    backend.compose(&request, &target, true).await?
                };
                let plan = select_prepared_plan(prepared, &fresh.value, &request.agent_id)?;
                (
                    plan,
                    prepared.plan_identity.clone(),
                    serde_json::to_value(&prepared.model).unwrap_or(Value::Null),
                    fresh.tool_names,
                    fresh.app_server_state,
                    fresh.tool_definitions,
                    fresh.catalog_guard,
                    fresh.head_route_projection,
                )
            }
            None => {
                let plan = if probe {
                    backend.compose_probe(&request, &target, true).await?
                } else {
                    backend.compose(&request, &target, true).await?
                };
                (
                    plan.value,
                    plan.identity,
                    serde_json::to_value(&request.model).unwrap_or(Value::Null),
                    plan.tool_names,
                    plan.app_server_state,
                    plan.tool_definitions,
                    plan.catalog_guard,
                    plan.head_route_projection,
                )
            }
        };
        let mut binding = prefrontal_core_store::runner_head::RunnerHeadBinding {
            agent_id: request.agent_id.clone(),
            runner_module: request.runner_module.clone(),
            harness: harness.to_owned(),
            native_session: native_session.clone(),
            project_root: request.project_root.clone(),
            model: plan_model.clone(),
            plan: plan_value.clone(),
            plan_identity: plan_identity.clone(),
            host_started_at_ms: None,
            adopted_at_ms: None,
        };
        self.record_composed_runner_head_plan(
            &binding,
            &app_server_state,
            &tool_definitions,
            crate::clock::now_ms(),
            catalog_guard.as_ref(),
            head_route_projection,
            None,
        )
        .await?;
        if broca_probe {
            self.bind_broca_head(&binding, &target, backend).await?;
            return Ok(json!({
                "agent_id": request.agent_id,
                "runner_module": request.runner_module,
                "native_session": native_session,
                "plan_identity": plan_identity,
                "tools": tool_names,
                "awaiting_first_send": true,
            }));
        }
        if harness == "broca" {
            import_broca_head_plan(target.port.as_ref(), &plan_value)?;
        }
        let mut outcome = self
            .apply_runner_head_plan(
                &binding,
                target.port.as_ref(),
                &target.describe,
                &request.model,
                backend,
                false,
            )
            .await;
        if prepared.is_some()
            && outcome
                .as_ref()
                .is_err_and(|failure| crate::runner_head::plan_stale(&failure.error))
        {
            let fresh = if probe {
                backend.compose_probe(&request, &target, true).await?
            } else {
                backend.compose(&request, &target, true).await?
            };
            if fresh.identity != binding.plan_identity {
                // The prepared file records what the export used, not this retry.
                binding = self
                    .record_recomposed_runner_head_plan(&binding, &fresh)
                    .await?;
                tool_names = fresh.tool_names;
                outcome = self
                    .apply_runner_head_plan(
                        &binding,
                        target.port.as_ref(),
                        &target.describe,
                        &request.model,
                        backend,
                        false,
                    )
                    .await;
            }
        }
        let outcome = outcome.map_err(|failure| failure.error)?;
        let now = crate::clock::now_ms();
        let mut notice_hold = None;
        if outcome.adopt.is_some() {
            // The head now lives on the runner, so the notices held through its
            // move go to the runner's session.
            if let Some(hold) = prepared.as_ref().and_then(|prepared| prepared.notice_hold) {
                notice_hold = Some(crate::runner_head::lift_notice_hold(
                    &self.store,
                    &request.agent_id,
                    hold,
                    now,
                )?);
            }
        }
        Ok(json!({
            "agent_id": request.agent_id,
            "runner_module": request.runner_module,
            "native_session": native_session,
            "plan_identity": binding.plan_identity,
            "tools": tool_names,
            "host_start": outcome.host_start,
            "adopt": outcome.adopt,
            "adopt_pending": outcome.adopt.is_none().then_some(
                "the runner does not declare adopt yet; repeat this op once it does"
            ),
            "notice_hold": notice_hold,
        }))
    }

    pub(crate) fn check_broca_probe_session(
        &self,
        agent_id: &str,
        session: &str,
    ) -> Result<(), ErrorBody> {
        match self
            .store
            .runner_head_probe_broca_session_owner(session)
            .map_err(|error| refuse("runner_head_store", error.to_string()))?
        {
            Some(owner) if owner == agent_id => Ok(()),
            Some(_) => Err(refuse("scenario_session_mismatch", "This Broca session belongs to another probe, so this probe can't adopt it. Nothing changed.")),
            None => Err(refuse("scenario_session_unknown", "Core has no record that a reset created this Broca session for this probe, so it can't be adopted. Core records that only for sessions created since adoption was added; reset to a new session instead. Nothing changed.")),
        }
    }

    async fn apply_runner_head_plan(
        &self,
        binding: &prefrontal_core_store::runner_head::RunnerHeadBinding,
        port: &dyn RunnerHeadPort,
        describe: &Value,
        model: &crate::runner_head::ModelRef,
        backend: &dyn RunnerHeadStartBackend,
        fresh_probe: bool,
    ) -> Result<crate::runner_head::StartOutcome, crate::runner_head::StartFailure> {
        if binding.harness == "broca" {
            import_broca_head_plan(port, &binding.plan)?;
        }
        // The runner fetches plan items under the head's scope, so the head's
        // runner binding must have reached the daemon before host_start is sent.
        backend.sync_binding().await?;
        let outcome = start_and_adopt_classified(
            port,
            describe,
            &binding.plan,
            &binding.plan_identity,
            model,
            fresh_probe,
        )
        .await
        .inspect_err(|failure| log_runner_head_plan_refusal(binding, &failure.error))?;
        let now = crate::clock::now_ms();
        self.store
            .mark_runner_head_host_started(&binding.agent_id, &binding.plan_identity, now)
            .map_err(|error| refuse("runner_head_store", error.to_string()))?;
        if outcome.adopt.is_some() {
            self.store
                .mark_runner_head_adopted(&binding.agent_id, &binding.plan_identity, now)
                .map_err(|error| refuse("runner_head_store", error.to_string()))?;
        }
        backend.register(binding).await;
        Ok(outcome)
    }

    /// Broca creates a new session on its first plan-bearing send, or installs
    /// the plan on an imported session's first send. Record a core-owned binding
    /// without probing, subscribing, or treating the plan as installed yet.
    async fn bind_broca_head(
        &self,
        binding: &prefrontal_core_store::runner_head::RunnerHeadBinding,
        _target: &RunnerHeadPlanTarget,
        backend: &dyn RunnerHeadStartBackend,
    ) -> Result<(), ErrorBody> {
        backend.sync_binding().await?;
        self.store
            .await_typed_runner_head_first_send(binding, crate::clock::now_ms())
            .map_err(|error| refuse("runner_head_store", error.to_string()))?;
        // Register the session now, as the other runners' starts do. A fresh
        // session (a reset or a restart) otherwise stays unknown to Entorhinal,
        // and apps can't read it, until something else registers it.
        backend.register(binding).await;
        Ok(())
    }

    pub async fn resolve_head_attestations(
        &self,
        binding: &prefrontal_core_store::runner_head::RunnerHeadBinding,
        refs: &[prefrontal_core::attestation::AttestationRef],
        call_key: Option<&str>,
    ) -> Result<Vec<prefrontal_core::attestation::VerifiedWords>, ErrorBody> {
        use crate::attestation;
        let typed = refs.iter().any(|reference| {
            matches!(
                reference,
                prefrontal_core::attestation::AttestationRef::UserMessage { .. }
            )
        });
        if !typed {
            return attestation::resolve(
                self.store.as_ref(),
                &binding.native_session,
                Some(&binding.agent_id),
                refs,
                call_key,
                None,
            )
            .await;
        }
        let port = self
            .head_attestation_port(binding)
            .await
            .map_err(|_| attestation::refusal("attest_runner_unavailable"))?;
        attestation::resolve(
            self.store.as_ref(),
            &binding.native_session,
            Some(&binding.agent_id),
            refs,
            call_key,
            Some(&port),
        )
        .await
    }

    pub(crate) async fn head_attestation_port(
        &self,
        binding: &prefrontal_core_store::runner_head::RunnerHeadBinding,
    ) -> Result<HeadAttestationPort, ErrorBody> {
        use crate::runner_head::RunnerHeadPort;
        let (runner, _) = self
            .runner_head_port(
                &binding.agent_id,
                &binding.harness,
                &binding.native_session,
                Path::new(&binding.project_root),
                &binding.runner_module,
            )
            .await?;
        let description = runner.call("role.describe", json!({})).await?;
        Ok(HeadAttestationPort {
            runner,
            description,
            serializer_profile: crate::attestation::serializer_profile_for_harness(
                &binding.harness,
            ),
            plan: binding.plan.clone(),
        })
    }

    /// The `role.describe` answer of the runner hosting `binding`, read on the
    /// head's own scoped route. A shared connection answers from its describe
    /// cache while that is fresh.
    pub async fn runner_head_describe(
        &self,
        binding: &prefrontal_core_store::runner_head::RunnerHeadBinding,
    ) -> Result<Value, ErrorBody> {
        let (mut port, _) = self
            .runner_head_port(
                &binding.agent_id,
                &binding.harness,
                &binding.native_session,
                Path::new(&binding.project_root),
                &binding.runner_module,
            )
            .await?;
        port.describe().await
    }

    /// The head's scoped route to `module`, bound to the native `harness`
    /// session the runner hosts, after the head's scope is synced to the
    /// daemon. Its connection is the one cached for the head's scope and
    /// runner (see [`RunnerHeadPortCache`]).
    async fn runner_head_port(
        &self,
        agent_id: &str,
        harness: &str,
        native_session: &str,
        root: &Path,
        module: &str,
    ) -> Result<(SubcRunnerHeadPort, HeadScope), ErrorBody> {
        self.runner_head_port_with(agent_id, harness, native_session, root, module, true)
            .await
    }

    /// Like [`Self::runner_head_port`], on a connection of the port's own. A
    /// subscription holds its connection for the stream's life and closes it
    /// when the stream ends, which a shared connection must not do.
    async fn runner_head_port_dedicated(
        &self,
        agent_id: &str,
        harness: &str,
        native_session: &str,
        root: &Path,
        module: &str,
    ) -> Result<(SubcRunnerHeadPort, HeadScope), ErrorBody> {
        self.runner_head_port_with(agent_id, harness, native_session, root, module, false)
            .await
    }

    async fn runner_head_port_with(
        &self,
        agent_id: &str,
        harness: &str,
        native_session: &str,
        root: &Path,
        module: &str,
        shared: bool,
    ) -> Result<(SubcRunnerHeadPort, HeadScope), ErrorBody> {
        let head_scope: HeadScope = self
            .store
            .resolve_head_scope(native_session)
            .map_err(|error| refuse(error.code(), error.message()))?;
        if head_scope.agent_id != agent_id {
            return Err(refuse(
                "runner_head_scope_mismatch",
                format!(
                    "session {native_session} belongs to agent {}, not {agent_id}",
                    head_scope.agent_id
                ),
            ));
        }
        let port = self
            .runner_head_port_for_scope(head_scope.clone(), harness, root, module, shared)
            .await?;
        Ok((port, head_scope))
    }

    /// Send one prompt into an adopted runner head's session as `send_id`, on
    /// `model` (`{provider, model, variant?}`). `Ok` requires a `step` or `turn`
    /// delivery receipt. A pending reply, even with a run id, returns `Err` so
    /// the caller keeps the prompt pending. A repeat with the same send id is
    /// answered from the runner's own record, so retrying is safe.
    pub async fn runner_head_send_prompt(
        &self,
        agent_id: &str,
        send_id: &str,
        prompt: &str,
        model: Value,
    ) -> Result<(), String> {
        let reply = self
            .runner_head_send(
                agent_id,
                json!({"send_id": send_id, "prompt": prompt, "model": model}),
            )
            .await;
        prompt_delivery_result(reply)
    }

    /// Resolve the move's agent, residence and scoped route, and read the
    /// runner's advertised capabilities. Shared by adopt and prepare so both
    /// compose from the same inputs.
    async fn runner_head_plan_target(
        &self,
        request: &AdoptRequest,
    ) -> Result<RunnerHeadPlanTarget, ErrorBody> {
        let agent = self
            .store
            .get_agent_row(&request.agent_id)
            .map_err(|error| refuse("runner_head_store", error.to_string()))?
            .ok_or_else(|| {
                refuse(
                    "runner_head_unknown_agent",
                    format!("no agent {}", request.agent_id),
                )
            })?;
        let residence = agent.residence.as_ref().ok_or_else(|| {
            refuse(
                "runner_head_no_residence",
                format!("agent {} has no residence to move", request.agent_id),
            )
        })?;
        let (harness, native_session) = movable_session(&request.agent_id, residence)?;
        let root = PathBuf::from(&request.project_root);
        let (mut port, head_scope) = self
            .runner_head_port(
                &request.agent_id,
                harness,
                &native_session,
                &root,
                &request.runner_module,
            )
            .await?;
        let describe = check_runner_head_describe(&request.runner_module, port.describe().await)?;
        if !crate::fetch_plan::admission::describe_advertises_plans(&describe) {
            return Err(refuse(
                "runner_head_plans_unadvertised",
                format!(
                    "{} does not declare plans, so a head plan cannot be applied",
                    request.runner_module
                ),
            ));
        }
        let runner_capabilities = runner_capabilities(&describe);
        Ok(RunnerHeadPlanTarget {
            harness,
            native_session,
            root,
            port: Box::new(port),
            head_scope,
            describe,
            runner_capabilities,
        })
    }

    /// Core's data dir for prepared runner-head plans: the directory holding
    /// the store file.
    fn runner_head_data_dir(&self) -> Result<PathBuf, ErrorBody> {
        self.data_dir().map(Path::to_path_buf).ok_or_else(|| {
            refuse(
                "runner_head_store",
                "core has no data directory for prepared runner-head plans",
            )
        })
    }

    /// Compose a head's plan from its providers' preflights, under the head's
    /// own scope, for the model its host starts on. With `compaction`, the
    /// head compacts when its runner is a benchmarked pair; without it, or
    /// with the benchmarked-pair list empty, this composes the plain head plan.
    async fn compose_runner_head_plan(
        &self,
        root: &Path,
        runner_module: &str,
        model: &crate::runner_head::ModelRef,
        runner_capabilities: RunnerCapabilities,
        head_scope: HeadScope,
        compaction: bool,
        describe: &Value,
    ) -> Result<crate::fetch_plan::plan::FetchPlan, ErrorBody> {
        let probe = self
            .store
            .runner_head_is_probe(&head_scope.agent_id)
            .map_err(|error| refuse("runner_head_store", error.to_string()))?;
        self.compose_runner_head_plan_mode(
            root,
            runner_module,
            model,
            runner_capabilities,
            head_scope,
            compaction,
            describe,
            probe,
            ProviderWait::All,
        )
        .await
    }

    async fn compose_runner_head_plan_mode(
        &self,
        root: &Path,
        runner_module: &str,
        model: &crate::runner_head::ModelRef,
        runner_capabilities: RunnerCapabilities,
        head_scope: HeadScope,
        compaction: bool,
        describe: &Value,
        probe: bool,
        wait: ProviderWait,
    ) -> Result<crate::fetch_plan::plan::FetchPlan, ErrorBody> {
        self.compose_runner_head_plan_on_catalog(
            root,
            runner_module,
            model,
            runner_capabilities,
            head_scope,
            compaction,
            describe,
            probe,
            wait,
        )
        .await
        .map(|(plan, _)| plan)
    }

    /// Also answers the module catalog the plan was composed from. A module
    /// that was away then isn't in the plan, and only that catalog shows why.
    async fn compose_runner_head_plan_on_catalog(
        &self,
        root: &Path,
        runner_module: &str,
        model: &crate::runner_head::ModelRef,
        runner_capabilities: RunnerCapabilities,
        head_scope: HeadScope,
        compaction: bool,
        describe: &Value,
        probe: bool,
        wait: ProviderWait,
    ) -> Result<(crate::fetch_plan::plan::FetchPlan, Vec<Value>), ErrorBody> {
        let require_complete_fetches = wait != ProviderWait::Never;
        let captured = self.capture_runner_head_persona(&head_scope.agent_id, root, probe)?;
        let (configuration, _) = &captured;
        // A read-only probe keeps its own fixed tools and isn't configured.
        let mandatory: Vec<String> = configuration
            .as_ref()
            .filter(|_| !probe)
            .into_iter()
            .flat_map(|input| input.mandatory_capabilities())
            .map(str::to_owned)
            .collect();
        let deadline = crate::fetch_plan::production::launch_preflight_deadline();
        let modules = if require_complete_fetches {
            crate::fetch_plan::required::settled_modules(&mandatory, deadline, || {
                self.daemon_catalog_modules()
            })
            .await
        } else {
            // A refresh can run ahead of the catalog watch during a restart.
            crate::catalog_follower::read_daemon_catalog_modules_once(self.connection_file()).await
        }
        .map_err(|error| refuse(error.code, error.message))?;
        if let Some(unserved) = crate::fetch_plan::required::still_starting(&modules, &mandatory)
            .filter(|_| require_complete_fetches)
        {
            return Err(unserved.refusal());
        }
        let machine_id = self
            .store
            .get_local_machine_binding()
            .ok()
            .flatten()
            .map(|binding| binding.machine_id)
            .unwrap_or_default();
        let previous = self
            .store
            .runner_head_binding(&head_scope.agent_id)
            .map_err(|error| refuse("runner_head_store", error.to_string()))?
            .filter(|binding| {
                !binding.plan_identity.is_empty()
                    && binding.native_session == head_scope.session_id
                    && binding.runner_module == runner_module
                    && binding.harness == head_scope.harness
            });
        let same_reader_binding = previous.is_some();
        let mut preset_required = None;
        let mut accepted_head = None;
        let app_server_state = if let Some(previous) = previous {
            preset_required = crate::runner_head_refresh::system_text_preset_refusal(
                &self.store,
                &previous.agent_id,
            )?
            .filter(|provider| provider_confirms_preset_required(&modules, provider));
            // Adopting or preparing a head still needs every provider's answer.
            if !require_complete_fetches && previous.adopted_at_ms.is_some() {
                accepted_head = Some(crate::runner_head_refresh::AcceptedHead::load(
                    &self.store,
                    &previous,
                    crate::clock::now_ms(),
                )?);
            }
            self.store
                .typed_runner_head_app_server(&previous)
                .map_err(|error| refuse("runner_head_store", error.to_string()))?
                .unwrap_or_else(|| crate::fetch_plan::app_server::State::from_plan(&previous.plan))
                .for_plan(&previous.plan)
        } else {
            Default::default()
        };
        let accepted_hooks = accepted_head
            .as_ref()
            .map(crate::runner_head_refresh::AcceptedHead::step_transform_items)
            .unwrap_or_default();
        let hook_policy = crate::fetch_plan::module_hooks::policy::read(
            &self.store,
            self.connection_file(),
            &modules,
        )
        .await
        .map_err(|error| refuse(error.code, error.message))?;
        let preflighter = crate::fetch_plan::production::head_preflighter(
            self.connection_file(),
            &machine_id,
            head_scope.clone(),
        )
        .with_hook_policy(hook_policy)
        .with_runner(runner_module, crate::runner_head::declared_groups(describe))
        .with_app_server_state(app_server_state)
        .with_accepted_head(accepted_head)
        .with_catalog_model(model.plan_model())
        .with_read_only_repository(probe)
        .with_required_fetches(require_complete_fetches)
        .with_required_capabilities(crate::fetch_plan::required::RequiredCapabilities {
            tags: mandatory,
            wait: require_complete_fetches,
            accepted_hooks,
            hooked: Default::default(),
        })
        .with_system_text_preset_required(preset_required.clone());
        let preflighter = if configuration
            .as_ref()
            .is_some_and(|input| input.guard.persona.is_some())
        {
            preflighter
        } else {
            preflighter.with_catalog_persona(&self.store, &head_scope.agent_id)?
        };
        let attempt = PlanAttempt {
            preflighter: &preflighter,
            modules: &modules,
            root,
            runner_module,
            model,
            runner_capabilities,
            head_scope: &head_scope,
            compaction,
            describe,
            probe,
            same_reader_binding,
            preset_required: &preset_required,
            deadline,
        };
        if wait != ProviderWait::NeededOnly {
            let plan = self.compose_plan_attempt(&attempt, captured).await?;
            return Ok((plan, modules));
        }
        // An attempt uses up what was read of the persona and configuration.
        let captured = Mutex::new(Some(captured));
        let (mut plan, left_out) = crate::fetch_plan::new_session::compose(
            &preflighter,
            &head_scope.agent_id,
            &modules,
            root,
            runner_capabilities.declares_delivery_order,
            deadline,
            || async {
                let first = captured.lock().unwrap().take();
                let captured = match first {
                    Some(captured) => captured,
                    None => self.capture_runner_head_persona(&head_scope.agent_id, root, probe)?,
                };
                self.compose_plan_attempt(&attempt, captured).await
            },
        )
        .await?;
        plan.left_out_providers = Some(left_out);
        Ok((plan, modules))
    }

    /// Compose a head's plan once from what its providers answer now.
    async fn compose_plan_attempt<P: crate::fetch_plan::preflight::PreflightPort>(
        &self,
        attempt: &PlanAttempt<'_, P>,
        (configuration, persona_options): CapturedPersona,
    ) -> Result<crate::fetch_plan::plan::FetchPlan, ErrorBody> {
        let PlanAttempt {
            preflighter,
            modules,
            root,
            runner_module,
            model,
            runner_capabilities,
            head_scope,
            compaction,
            describe,
            probe,
            same_reader_binding,
            preset_required,
            deadline,
        } = *attempt;
        let benchmarked = crate::fetch_plan::plan::head_compaction_benchmarks(&head_scope.harness);
        if compaction && benchmarked.is_empty() {
            tracing::warn!(
                runner_module,
                harness = head_scope.harness,
                "plan_compaction_omitted reason=harness_not_benchmarked"
            );
        }
        let mut spec = compose_head_spec(
            preflighter,
            modules,
            root,
            runner_module,
            model,
            runner_capabilities,
            // A runner-hosted head may compact only for a benchmarked pair
            // naming this runner, and a refresh only when its session was
            // adopted compacting. Every other head path passes no gate and
            // keeps the plain preflight.
            compaction.then_some(HeadCompaction {
                runner_module,
                benchmarked,
            }),
            deadline,
        )
        .await?;
        let broca = runner_module == crate::session_ref::BROCA_RUNNER;
        let confined = self
            .confine_window_canary_plan(&head_scope.agent_id, &mut spec, preflighter, root)
            .await?;
        option_delivery::stamp(&mut spec, &persona_options);
        let mut ability_delivery = None;
        if !confined {
            crate::head_reader::compose_readers(
                &self.store,
                &head_scope.agent_id,
                &mut spec,
                runner_capabilities.declares_app_readers && same_reader_binding,
                crate::clock::now_ms(),
            )?;
            let served = self
                .compose_runner_core_tools(
                    &mut spec,
                    modules,
                    root,
                    &head_scope.agent_id,
                    probe,
                    !broca,
                    &describe["capabilities"],
                    &persona_options,
                )
                .await?;
            let omitted = spec
                .tool_items
                .iter()
                .find(|item| prefrontal_core::is_self(&item.item.provider))
                .and_then(|item| {
                    item.item
                        .params
                        .get(crate::runner_head_tools::OMIT_HEAD_TOOLS_PARAM)
                })
                .and_then(Value::as_array)
                .map_or(&[][..], Vec::as_slice);
            let mut admitted = crate::runner_head_tools::admitted_plexus_head_search(omitted);
            let probe_status = if probe {
                Ok(true)
            } else {
                self.store.runner_head_is_probe(&head_scope.agent_id)
            };
            if crate::runner_head_tools::admits_ability_use(omitted, probe_status.as_ref().copied())
            {
                use prefrontal_core_store::agent_configuration::ConfigurationDelivery::Search;
                ability_delivery = configuration
                    .as_ref()
                    .map_or(Some(Search), |input| input.ability_use_delivery());
            }
            let mut cerebellum =
                crate::runner_head_tools::admitted_cerebellum_head_tools(omitted, probe_status);
            if let Some(configuration) = &configuration {
                admitted.retain(|name| configuration.allows_runner_served_head_tool(name));
                cerebellum.retain(|name| configuration.allows_runner_served_head_tool(name));
            }
            crate::fetch_plan::production::add_cerebellum_head_tools(
                preflighter,
                &mut spec,
                modules,
                root,
                &cerebellum,
            )
            .await;
            crate::fetch_plan::production::add_plexus_head_tools(
                preflighter,
                &mut spec,
                modules,
                root,
                &admitted,
            )
            .await;
            if probe {
                crate::scenario::confine_plan(&mut spec);
            } else if served.allows_runner_head_remote_tools()
                && runner_capabilities.declares_tool_routes
            {
                match self.remote_providers.routing_inventory().await {
                    Ok(inventory) => spec.tool_routes = inventory.tool_routes(),
                    Err(error) => {
                        tracing::debug!(%error, "Could not read Callosum remote providers for runner head plan")
                    }
                }
            }
        }
        let mut plan = self
            .finish_configured_head_plan(
                spec,
                preflighter,
                modules,
                root,
                head_scope,
                runner_module,
                describe,
                model,
                probe,
                confined,
                configuration,
                ability_delivery,
            )
            .await?;
        plan.head_route_projection = Some(persona_options.into_route_projection(confined));
        plan.system_text_preset_required = preset_required.clone();
        Ok(plan)
    }

    fn capture_runner_head_persona(
        &self,
        agent_id: &str,
        root: &Path,
        probe: bool,
    ) -> Result<CapturedPersona, ErrorBody> {
        crate::persona::ledger::local_upgrade::check_local_persona_available(&self.store, agent_id)
            .map_err(|error| Self::persona_cutover_unavailable(agent_id, error))?;
        let configuration = self.capture_head_plan_input(agent_id, root)?;
        let probe_options = if probe {
            self.store
                .agent_persona_options(agent_id)
                .map_err(option_store_error)?
        } else {
            Default::default()
        };
        let saved = configuration
            .as_ref()
            .map_or(&probe_options, |input| &input.saved_options);
        let revision = configuration
            .as_ref()
            .and_then(|input| input.guard.persona.as_ref());
        let fallback;
        let revision = if let Some(revision) = revision {
            Some((&revision.payload_json, &revision.source_revision_hash))
        } else {
            fallback = self.head_message_revision(agent_id, true)?;
            fallback
                .as_ref()
                .map(|revision| (&revision.payload_json, &revision.source_revision_hash))
        };
        let mut options =
            HeadPersonaOptions::resolve(revision.map(|(payload, _)| payload.as_str()), saved)?;
        options.revision = revision.map(|(_, hash)| hash.clone());
        options.select_tool_groups(configuration.as_ref(), probe)?;
        Ok((configuration, options))
    }

    async fn record_composed_runner_head_plan(
        &self,
        binding: &prefrontal_core_store::runner_head::RunnerHeadBinding,
        app_server: &crate::fetch_plan::app_server::State,
        tools: &prefrontal_core_store::runner_head_typed::ToolDefinitions,
        now: i64,
        guard: Option<&prefrontal_core_store::catalog_plan::Guard>,
        routes: Option<prefrontal_core_store::runner_head_typed::RouteProjection>,
        left_out: Option<
            BTreeMap<String, prefrontal_core_store::runner_head_typed::ProviderAbsence>,
        >,
    ) -> Result<prefrontal_core_store::runner_head::RunnerHeadBinding, ErrorBody> {
        let binding =
            plan_refresh::admit_plan(&self.store, binding, false, now, guard, routes, left_out)?;
        self.store
            .record_typed_runner_head_app_server(&binding, app_server, now)
            .map_err(|error| refuse("runner_head_store", error.to_string()))?;
        if let Some(tools) = crate::fetch_plan::tool_definitions::for_plan(&binding.plan, tools) {
            self.store
                .seed_runner_head_tool_snapshot(&binding, &tools)
                .map_err(|error| refuse("runner_head_store", error.to_string()))?;
        }
        Ok(binding)
    }

    async fn record_recomposed_runner_head_plan(
        &self,
        binding: &prefrontal_core_store::runner_head::RunnerHeadBinding,
        plan: &crate::fetch_plan::plan::FetchPlan,
    ) -> Result<prefrontal_core_store::runner_head::RunnerHeadBinding, ErrorBody> {
        let mut replacement = binding.clone();
        replacement.plan = plan.value.clone();
        replacement.plan_identity = plan.identity.clone();
        self.record_composed_runner_head_plan(
            &replacement,
            &plan.app_server_state,
            &plan.tool_definitions,
            crate::clock::now_ms(),
            plan.catalog_guard.as_ref(),
            plan.head_route_projection.clone(),
            plan.left_out_providers.clone(),
        )
        .await
    }
}

/// The configuration and persona options that shape one head plan.
type CapturedPersona = (
    Option<crate::agent_configuration::HeadPlanInput>,
    HeadPersonaOptions,
);

/// Which silent tool providers a head's plan waits for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ProviderWait {
    /// A refresh: the session keeps what it has from a silent provider.
    Never,
    /// The plan needs every provider's answer.
    All,
    /// A new session, which goes on without a silent provider once the plan
    /// holds everything the session needs.
    NeededOnly,
}

/// What every attempt at one head plan is composed from.
struct PlanAttempt<'a, P> {
    preflighter: &'a crate::fetch_plan::preflight::Preflighter<P>,
    modules: &'a [Value],
    root: &'a Path,
    runner_module: &'a str,
    model: &'a crate::runner_head::ModelRef,
    runner_capabilities: RunnerCapabilities,
    head_scope: &'a HeadScope,
    compaction: bool,
    describe: &'a Value,
    probe: bool,
    same_reader_binding: bool,
    preset_required: &'a Option<String>,
    deadline: tokio::time::Instant,
}

pub(crate) struct HeadPersonaOptions {
    values: prefrontal_core_store::agent_configuration::PersonaOptionValues,
    pub(crate) message_tool: crate::persona::manifest::OptionMessageTool,
    has_reply_option: bool,
    tool_groups: crate::fetch_plan::head_tool_groups::Selection,
    revision: Option<String>,
}

impl HeadPersonaOptions {
    pub(crate) fn resolve(
        payload_json: Option<&str>,
        saved: &prefrontal_core_store::agent_configuration::PersonaOptionValues,
    ) -> Result<Self, ErrorBody> {
        use crate::persona::manifest::{
            effective_message_tool, effective_options, revision_options,
        };

        let declarations = payload_json
            .map(|payload| {
                let payload: Value = serde_json::from_str(payload)?;
                revision_options(&payload["manifest"])
            })
            .transpose()
            .map_err(|error| refuse("persona_parse_failure", error.to_string()))?
            .unwrap_or_default();
        let values = effective_options(&declarations, Some(saved));
        let message_tool = effective_message_tool(&declarations, &values);
        Ok(Self {
            values,
            message_tool,
            has_reply_option: declarations.iter().any(|option| {
                option
                    .values
                    .iter()
                    .any(|value| value.message_tool.is_some())
            }),
            tool_groups: Default::default(),
            revision: None,
        })
    }

    pub(crate) fn select_tool_groups(
        &mut self,
        input: Option<&crate::agent_configuration::HeadPlanInput>,
        probe: bool,
    ) -> Result<(), ErrorBody> {
        self.tool_groups = match input {
            Some(input) => input.head_tool_groups(self.has_reply_option)?,
            // Probes capture the built-in persona without configuration rows.
            None => crate::fetch_plan::head_tool_groups::Selection::from_choices(
                &[],
                &[],
                probe,
                self.has_reply_option,
            )?,
        };
        Ok(())
    }

    fn message_tools_by_tag(&self) -> bool {
        !self.has_reply_option && !self.tool_groups.protected
    }
}

pub(crate) fn option_store_error(_: impl std::fmt::Display) -> ErrorBody {
    refuse("store_error", "Prefrontal couldn't read the head's persona state from its store, so no prompt text was composed. Retry.")
}

#[cfg(test)]
mod tests;

#[cfg(test)]
pub(crate) fn persona_option_test_head(runtime: &ManagerRuntime) -> String {
    persona_option_test_head_at(runtime, 1)
}

#[cfg(test)]
pub(crate) fn persona_option_test_head_at(runtime: &ManagerRuntime, created_at_ms: i64) -> String {
    use prefrontal_core_store::agent_registry::{
        AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
    };
    let machine = runtime.store.ensure_local_machine_binding().unwrap();
    runtime
        .store
        .create_agent_row(&CreateAgentRow {
            name: "Option test head".into(),
            tag: "head".into(),
            role: AgentRole::Head,
            project_id: Some("persona-option-project".into()),
            workspace_id: None,
            persona_ref: None,
            residence: AgentResidence {
                machine_id: machine.machine_id,
                harness: ResidenceHarness::OpenCode2,
                address_json:
                    json!({"session": "ses_options", "project_root": runtime.data_dir().unwrap()})
                        .to_string(),
                epoch: 1,
                state: ResidenceState::Live,
            },
            created_at_ms,
        })
        .unwrap()
        .agent_id
}

/// Inbox deliveries and status stamps use the head's scoped runner route.
pub(crate) struct RuntimeRunnerHeadSender(pub(crate) std::sync::Arc<ManagerRuntime>);

impl ManagerRuntime {
    /// After an ask or worker mutation commits, follow every queued send so a
    /// notice the mutation made stale (a question just answered, a worker just
    /// cancelled) is retracted before its runner delivers it. This runs
    /// outside any SQLite write transaction.
    ///
    /// The pass runs in the background: it checks each head's sends in turn,
    /// and a restarting runner can run out each call's route deadline. It must
    /// not hold the mutating tool reply while that happens.
    ///
    /// One case waits briefly: a runner head that made the mutation with its
    /// own tool. Its runner may deliver that head's queued sends as soon as
    /// the tool returns, so the reply waits up to
    /// [`QUEUED_RECHECK_REPLY_WAIT`] for that head's own sends only. Every
    /// other head's sends never hold the reply.
    pub async fn recheck_queued_notices_after_mutation(
        self: &std::sync::Arc<Self>,
        method: &str,
        caller_head: Option<&str>,
    ) {
        if !matches!(
            method,
            "ask.persist_answer"
                | "ask.resolve_user_ask"
                | "ask.resolve_user_ask_checked"
                | "manager.pause"
                | "manager.cancel"
                | "manager.discard"
                | "manager.prompt"
                | "session.notice"
                | "work.settle"
        ) {
            return;
        }
        // The adapters below own strong runtime and store references. Skip empty
        // passes so dropping the runtime can close the database and release its
        // single-writer lease without waiting for an idle task to be polled.
        match self.store.inbox_runner_head_queued_ids() {
            Ok(queued) if queued.is_empty() => return,
            Ok(_) => {}
            Err(error) => {
                tracing::warn!(%error, "runner head queued notices could not be read after mutation");
                return;
            }
        }
        let adapter = || {
            crate::inbox::runner_head::RunnerHeadAdapter::new(
                self.store.clone(),
                std::sync::Arc::new(RuntimeRunnerHeadSender(self.clone())),
            )
            .with_queue_state(self.inbox.runner_queue_state())
            .with_head_catalog(self.catalog_policy.clone())
        };
        reconcile_queued_after_mutation(
            adapter(),
            adapter(),
            method,
            caller_head,
            QUEUED_RECHECK_REPLY_WAIT,
        )
        .await;
    }
}

/// Follow every queued send after a mutation. The caller head's own sends
/// (when a runner head made the mutation) are awaited for at most `wait`;
/// every other head's sends are followed in the background. Returns whether
/// the awaited part finished within `wait` (true when nothing was awaited).
pub async fn reconcile_queued_after_mutation(
    background: crate::inbox::runner_head::RunnerHeadAdapter,
    caller: crate::inbox::runner_head::RunnerHeadAdapter,
    method: &str,
    caller_head: Option<&str>,
    wait: std::time::Duration,
) -> bool {
    let now = crate::clock::now_ms();
    let skip = caller_head.map(str::to_owned);
    tokio::spawn(async move {
        if let Err(error) = background
            .reconcile_queued_where(now, |head| skip.as_deref() != Some(head))
            .await
        {
            tracing::warn!(%error, "runner head queued notices could not be reconciled after mutation");
        }
    });
    let Some(head) = caller_head.map(str::to_owned) else {
        return true;
    };
    let own = tokio::spawn(async move {
        if let Err(error) = caller
            .reconcile_queued_where(now, |queued| queued == head)
            .await
        {
            tracing::warn!(%error, "runner head queued notices could not be reconciled after mutation");
        }
    });
    if tokio::time::timeout(wait, own).await.is_err() {
        eprintln!(
            "[{PREFRONTAL_MODULE_ID}] WARN: queued-notice recheck for the caller after {method} still running after {} ms; replying now, the recheck continues in the background",
            wait.as_millis()
        );
        return false;
    }
    true
}

/// How long a mutation's reply waits for the queued-notice recheck.
pub(crate) const QUEUED_RECHECK_REPLY_WAIT: std::time::Duration = std::time::Duration::from_secs(2);

pub fn queue_control_advertised(describe: &Value, method: &str) -> bool {
    // A runner can report delivery without being able to take a message back.
    // In particular, Pi supports receipts but cannot retract a handed-over send.
    let group = match method {
        cortexkit_role_llm_runner::ops::SESSION_SEND_STATUS => {
            cortexkit_role_llm_runner::capabilities::SEND_STATUS
        }
        cortexkit_role_llm_runner::ops::SESSION_RETRACT => "retract",
        _ => return false,
    };
    declares_group(describe, group)
}

#[test]
fn queued_notice_controls_require_only_their_own_runner_group() {
    use cortexkit_role_llm_runner::ops::{SESSION_RETRACT, SESSION_SEND_STATUS};

    let captured: Value = serde_json::from_str(include_str!(
        "llm_runner_consumer/fixtures/thalamus-role-describe.json"
    ))
    .unwrap();
    for method in [SESSION_RETRACT, SESSION_SEND_STATUS] {
        assert!(queue_control_advertised(&captured["result"], method));
        assert!(!queue_control_advertised(
            &json!({"capabilities":[]}),
            method
        ));
    }
    let retract_only = json!({"capabilities":["retract"]});
    assert!(queue_control_advertised(&retract_only, SESSION_RETRACT));
    assert!(!queue_control_advertised(
        &retract_only,
        SESSION_SEND_STATUS
    ));
    let status_only = json!({"capabilities":["send_status"]});
    assert!(queue_control_advertised(&status_only, SESSION_SEND_STATUS));
    assert!(!queue_control_advertised(&status_only, SESSION_RETRACT));
}

mod account_wait;
mod activity_reconcile;
mod catalog_turn;
mod inbox_delivery;
pub(crate) use port_cache::{RunnerHeadConnection, RunnerHeadPortCache, RunnerHeadPortKey};
pub(crate) type HeadPorts = RunnerHeadPortCache<crate::catalog_follower::CatalogConsumer>;
use prefrontal_base::runner_head_runtime::port_cache;
mod observation_port;
mod provider_outage;
mod residence_flip;
mod restart_prompt;
mod safety_filter;
mod turn_failures;
use crate::subscription_hub::read_access::RunnerHeadReadAccess;
use observation_port::RunnerHeadDescribeCache;
use observation_port::{
    spawn_baseline_reconcile, BaselineTrigger, RunnerHeadObservationPort,
    ScopedRunnerHeadObservationPort,
};
pub use turn_failures::{counts_as_failure, turn_failure_details};

struct RunnerHeadSubscription {
    read_access: std::sync::Arc<RunnerHeadReadAccess>,
    runtime: std::sync::Weak<ManagerRuntime>,
    binding: prefrontal_core_store::runner_head::RunnerHeadBinding,
    port: std::sync::Arc<dyn RunnerHeadObservationPort>,
    eligible: std::sync::atomic::AtomicBool,
    store: std::sync::Arc<prefrontal_core_store::AlfonsoCoreStore>,
    observation: std::sync::Mutex<RunnerHeadObservationState>,
    refreshing_head: std::sync::atomic::AtomicBool,
    head_refresh: tokio::sync::Notify,
    unknown_control_kinds: std::sync::Mutex<std::collections::BTreeSet<String>>,
    last_activity_reconcile: std::sync::Mutex<Option<std::time::Instant>>,
    reconciled_active_run: std::sync::Mutex<Option<String>>,
    reconciled_terminal_run: std::sync::Mutex<Option<String>>,
    /// The finished run whose result last failed to resolve, the stream
    /// position it failed at and how many times in a row. See
    /// [`FINISHED_RESULT_ATTEMPTS`].
    finish_failures: std::sync::Mutex<Option<(String, Option<Value>, u32)>>,
    #[cfg(any(test, feature = "test-support"))]
    turn_complete_stamps: std::sync::atomic::AtomicUsize,
}

impl prefrontal_core::held_memory::HoldsMemory for RunnerHeadSubscription {
    fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        let binding = std::mem::size_of::<Self>()
            + prefrontal_core::held_memory::serialized_bytes(&self.binding);
        report.measured(
            "runner_head.subscriptions",
            &self.observation,
            |state, _| {
                let seen = prefrontal_core::held_memory::serialized_bytes(&state.latest);
                (
                    1,
                    binding
                        + seen
                        + prefrontal_core::held_memory::serialized_bytes(&state.persisted),
                )
            },
        );
    }
}

struct RunnerHeadObservationState {
    latest: prefrontal_core_store::runner_head::RunnerHeadObservation,
    persisted: prefrontal_core_store::runner_head::RunnerHeadObservation,
    last_write: Option<std::time::Instant>,
}

/// How long a change other than the stream cursor may wait before it is saved.
/// Changes that decide a head's activity or turn effects are saved at once.
const OBSERVATION_SAVE_INTERVAL: Duration = Duration::from_secs(1);

/// How long a change to the stream cursor alone may wait before it is saved.
/// The cursor moves with every streamed frame, and only a subscription that
/// reopens after core stopped without closing it reads the saved one: closing
/// or stopping a subscription saves the latest cursor, and intake tolerates
/// replaying the frames after an older one.
const CURSOR_SAVE_INTERVAL: Duration = Duration::from_secs(10);

impl RunnerHeadObservationState {
    fn save_interval(&self) -> Duration {
        if self.latest.same_apart_from_cursor(&self.persisted) {
            CURSOR_SAVE_INTERVAL
        } else {
            OBSERVATION_SAVE_INTERVAL
        }
    }
}
/// How many times in a row one finished run's `run.result` may fail at the
/// same stream position before core settles that run's finish without its
/// result. Every failure closes the stream and the subscription hub reopens it
/// within seconds. A runner that is down refuses the reopen itself, so only
/// answers from a running runner count here.
const FINISHED_RESULT_ATTEMPTS: u32 = 10;

/// Pauses before reading a finished run's result again on a stream that has no
/// saved position yet. Reopening such a stream starts at the present, so the
/// runner need not send this finish again and its result would be lost.
const FIRST_RESULT_PAUSES: [Duration; 3] = [
    Duration::from_secs(1),
    Duration::from_secs(2),
    Duration::from_secs(4),
];

/// Runner refusal codes saying it holds no record of the run asked about.
const UNKNOWN_RUN_CODES: &[&str] = &["unknown_run", "not_found"];

/// What a finished run's `run.result` settled.
enum FinishedRunResult {
    /// The run's terminal result, for its turn-end effects.
    Ready(crate::llm_runner_consumer::LlmRunnerRunResultWithAwaits),
    /// No result will ever arrive: the runner holds no record of the run, or
    /// its result failed [`FINISHED_RESULT_ATTEMPTS`] times at one position.
    /// The finish is recorded without its result-side effects, so the stream
    /// can move past it.
    Settled(String),
}
fn subscription_key(binding: &prefrontal_core_store::runner_head::RunnerHeadBinding) -> String {
    subscription_key_for(&binding.into())
}

fn subscription_key_for(
    binding: &prefrontal_core_store::runner_head::RunnerHeadSubscriptionBinding,
) -> String {
    format!(
        "runner-head:{}",
        json!([
            binding.agent_id,
            binding.runner_module,
            binding.harness,
            binding.native_session,
            binding.project_root,
            binding.plan_identity,
            binding.adopted_at_ms
        ])
    )
}

impl ManagerRuntime {
    fn ensure_runner_head_subscription(
        self: &std::sync::Arc<Self>,
        binding: prefrontal_core_store::runner_head::RunnerHeadBinding,
        port: std::sync::Arc<dyn RunnerHeadObservationPort>,
    ) -> Result<(), String> {
        if !self
            .subscription_hub()
            .has_task_lifecycle_subscription(&subscription_key(&binding))
        {
            let reading = self
                .store
                .runner_head_observation(&binding.agent_id)
                .map_err(|e| e.to_string())?;
            if let (Some(busy), Some(at)) = (reading.busy, reading.observed_at_ms) {
                self.observe_runner_head_activity(&binding.native_session, busy, at);
            }
            let key = subscription_key(&binding);
            let subscription =
                std::sync::Arc::new(RunnerHeadSubscription::new(self, binding, port, reading));
            prefrontal_core::held_memory::track(&subscription);
            self.subscription_hub()
                .ensure_task_lifecycle_subscription(&key, subscription);
        }
        Ok(())
    }
}

impl RunnerHeadSubscription {
    fn new(
        runtime: &std::sync::Arc<ManagerRuntime>,
        binding: prefrontal_core_store::runner_head::RunnerHeadBinding,
        port: std::sync::Arc<dyn RunnerHeadObservationPort>,
        reading: prefrontal_core_store::runner_head::RunnerHeadObservation,
    ) -> Self {
        Self {
            read_access: runtime.subscription_hub().runner_head_read_access(
                &binding.agent_id,
                &binding.runner_module,
                &binding.harness,
                &binding.native_session,
                &binding.project_root,
            ),
            runtime: std::sync::Arc::downgrade(runtime),
            store: runtime.store.clone(),
            binding,
            port,
            eligible: std::sync::atomic::AtomicBool::new(true),
            observation: std::sync::Mutex::new(RunnerHeadObservationState {
                latest: reading.clone(),
                persisted: reading,
                last_write: None,
            }),
            refreshing_head: Default::default(),
            head_refresh: Default::default(),
            unknown_control_kinds: Default::default(),
            last_activity_reconcile: Default::default(),
            reconciled_active_run: Default::default(),
            reconciled_terminal_run: Default::default(),
            finish_failures: Default::default(),
            #[cfg(any(test, feature = "test-support"))]
            turn_complete_stamps: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    fn save_observation(
        &self,
        reading: prefrontal_core_store::runner_head::RunnerHeadObservation,
        force: bool,
    ) -> Result<(), String> {
        let mut state = self
            .observation
            .lock()
            .expect("runner head observation poisoned");
        let semantic_change = reading.busy != state.persisted.busy
            || reading.current_run != state.persisted.current_run
            || reading.paused_run != state.persisted.paused_run
            || reading.primary_registered != state.persisted.primary_registered
            || reading.last_finished_run != state.persisted.last_finished_run;
        state.latest = reading;
        self.persist_observation(&mut state, force || semantic_change)
    }

    fn persist_observation(
        &self,
        state: &mut RunnerHeadObservationState,
        force: bool,
    ) -> Result<(), String> {
        if state.latest == state.persisted
            || (!force
                && state
                    .last_write
                    .is_some_and(|at| at.elapsed() < state.save_interval()))
        {
            return Ok(());
        }
        if !self
            .store
            .record_runner_head_observation(&self.binding, &state.latest)
            .map_err(|e| e.to_string())?
        {
            return Err("runner head binding changed".into());
        }
        state.persisted = state.latest.clone();
        state.last_write = Some(std::time::Instant::now());
        Ok(())
    }

    fn flush_observation(&self, force: bool) -> Result<(), String> {
        let mut state = self
            .observation
            .lock()
            .expect("runner head observation poisoned");
        if state.latest == state.persisted {
            return Ok(());
        }
        self.persist_observation(&mut state, force)
    }

    fn runtime(&self) -> Result<std::sync::Arc<ManagerRuntime>, String> {
        self.runtime.upgrade().ok_or_else(|| "core stopped".into())
    }

    /// Read the result after `run_finished`, which already proves that the
    /// named run ended even if the runner uses a state we don't recognize.
    /// See [`FinishedRunResult::Settled`] for when core stops retrying.
    async fn finished_run_result(
        &self,
        run_id: &str,
        cursor: Option<&serde_json::Map<String, Value>>,
    ) -> Result<FinishedRunResult, String> {
        use crate::llm_runner_consumer::LlmRunnerLineageRunState as RunState;
        let failure = match self.port.result_with_awaits(run_id).await {
            Ok(result) if result.result.state == RunState::Unknown => {
                *self
                    .finish_failures
                    .lock()
                    .expect("finish failures poisoned") = None;
                return Ok(FinishedRunResult::Settled("unknown".into()));
            }
            Err(error) if UNKNOWN_RUN_CODES.contains(&error.code.as_str()) => {
                *self
                    .finish_failures
                    .lock()
                    .expect("finish failures poisoned") = None;
                return Ok(FinishedRunResult::Settled(error.code));
            }
            Ok(result) if result.result.run_id == run_id => {
                *self
                    .finish_failures
                    .lock()
                    .expect("finish failures poisoned") = None;
                return Ok(FinishedRunResult::Ready(result));
            }
            Ok(_) => "run.result did not name the finished run".to_owned(),
            Err(error) => error.message,
        };
        let position = cursor.cloned().map(Value::Object);
        let mut failures = self
            .finish_failures
            .lock()
            .expect("finish failures poisoned");
        let count = match failures.as_mut() {
            Some((run, at, count)) if run == run_id && *at == position => {
                *count += 1;
                *count
            }
            _ => {
                *failures = Some((run_id.to_owned(), position, 1));
                1
            }
        };
        if count >= FINISHED_RESULT_ATTEMPTS {
            *failures = None;
            return Ok(FinishedRunResult::Settled(failure));
        }
        Err(failure)
    }

    fn claim_activity_reconcile(&self) -> bool {
        let mut last = self
            .last_activity_reconcile
            .lock()
            .expect("runner activity reconcile time poisoned");
        if last.is_some_and(|at| at.elapsed() < Duration::from_secs(10)) {
            return false;
        }
        // Count attempts, including failed reads, so replaying an idle stream
        // cannot issue one session.head request for every message or tool event.
        *last = Some(std::time::Instant::now());
        true
    }

    async fn consume(
        &self,
        frame: cortexkit_role_llm_runner::subscribe::SubscribeEvent,
    ) -> Result<(), String> {
        use cortexkit_role_llm_runner::live::LiveEvent;
        let raw_event = frame.body.get("event");
        let named_run = raw_event
            .and_then(|event| event.get("run_id"))
            .and_then(Value::as_str)
            .filter(|run| !run.is_empty());
        let frame_run = named_run.or_else(|| frame.body.get("run_id").and_then(Value::as_str));
        if frame.kind != "control" {
            self.reconciled_active_run_pending(frame_run);
            return Ok(());
        }
        if frame.cursor.is_none() {
            return Err("runner control has no durable cursor".into());
        }
        let runtime = self.runtime()?;
        let mut reading = self
            .observation
            .lock()
            .expect("runner head observation poisoned")
            .latest
            .clone();
        let kind = raw_event
            .and_then(|event| event.get("type"))
            .and_then(Value::as_str);
        // Lenient LiveEvent deserialization maps unknown or malformed events to a
        // generic display-only signal, hiding run controls from activity intake.
        let event = raw_event.and_then(|raw| match LiveEvent::decode_strict(raw) {
            Ok(event) => Some(event),
            // The error can quote the event, and the event can carry message text.
            Err(_) => {
                let kind = kind.unwrap_or("<missing type>");
                if self.unknown_control_kinds.lock().expect("runner control kinds poisoned").insert(kind.to_owned()) {
                    tracing::warn!(agent_id = %self.binding.agent_id, kind,
                        "runner head sent a control event core doesn't recognize; keeping the head's current activity");
                }
                None
            }
        });
        if matches!(&event, Some(LiveEvent::RichUiChanged(_))) {
            // A stamp change does not affect head activity, but its cursor still advances.
            reading.cursor = frame.cursor.map(Value::Object);
            return self.save_observation(reading, false);
        }
        let mut reconciled_active_pending = self.reconciled_active_run_pending(frame_run);
        if let Some(LiveEvent::ToolChanged(change)) = &event {
            runtime.schedule_head_tool_refetch(&self.binding, change);
        }
        let trigger = match &event {
            Some(LiveEvent::RunStarted(_)) => Some(BaselineTrigger::RunStart),
            Some(LiveEvent::RunFinished(_) | LiveEvent::RunPaused(_)) => {
                Some(BaselineTrigger::RunEnd)
            }
            Some(LiveEvent::SessionRefreshFailed(failure))
                if failure.session == self.binding.native_session =>
            {
                Some(BaselineTrigger::RefreshFailure)
            }
            _ => None,
        };
        if let Some(trigger) = trigger {
            drop(spawn_baseline_reconcile(
                &self.runtime,
                &self.binding,
                &self.port,
                trigger,
            ));
        }
        let reconciled_terminal_run = self
            .reconciled_terminal_run
            .lock()
            .expect("runner head terminal run poisoned")
            .clone();
        let finished = |reading: &prefrontal_core_store::runner_head::RunnerHeadObservation,
                        run: &str| {
            reading.last_finished_run.as_deref() == Some(run)
                || reading
                    .recent_finished_runs
                    .iter()
                    .any(|ended| ended == run)
        };
        let covered = |reading: &_, run: &str| {
            turn_failures::covered_stream_turn(reading, run, frame.cursor.as_ref())
        };
        let activity = kind.is_some_and(activity_reconcile::is_activity);
        if self.pause_may_have_changed(&reading, &frame, event.as_ref(), frame_run, activity) {
            let had_paused_run = reading
                .paused_run
                .as_ref()
                .is_some_and(|pause| pause.paused_run_id().is_some());
            if let Ok(updated) = self.reconcile_activity().await {
                if updated.paused_run != reading.paused_run && !self.is_window_canary()? {
                    runtime
                        .inbox
                        .runner_head_inbox_boundary(&self.binding.agent_id);
                }
                reading = updated;
                reconciled_active_pending = self.reconciled_active_run_pending(frame_run);
            }
            if had_paused_run && matches!(&event, Some(LiveEvent::RunStarted(_))) {
                reading.cursor = frame.cursor.map(Value::Object).or(reading.cursor);
                return self.save_observation(reading, false);
            }
        }
        // Live attaches replay controls from the step in flight. A repeated start
        // must not move the activity clock or resurrect a run that just ended.
        let replayed_boundary = match &event {
            Some(LiveEvent::RunStarted(started)) => {
                reading.current_run.as_deref() == Some(&started.run_id)
                    || finished(&reading, &started.run_id)
                    || covered(&reading, &started.run_id)
                    || reconciled_terminal_run.as_deref() == Some(&started.run_id)
            }
            Some(LiveEvent::RunFinished(ended)) => {
                finished(&reading, &ended.run_id)
                    || (covered(&reading, &ended.run_id)
                        && !turn_failures::matches_recorded_turn(&reading, &ended.run_id))
            }
            _ => false,
        };
        if replayed_boundary {
            // Cursors are opaque, so a replay may temporarily move the cursor
            // backwards and cause cursor-only writes before reaching its prior
            // endpoint. Retry health is decided from that drained endpoint.
            reading.cursor = frame.cursor.map(Value::Object).or(reading.cursor);
            return self.save_observation(reading, false);
        }
        if let (true, Some("run_started"), Some(started)) =
            (reconciled_active_pending, kind, named_run)
        {
            reading = self.reconcile_conflicting_start().await?;
            if reading.current_run.as_deref() != Some(started) {
                reading.cursor = frame.cursor.map(Value::Object).or(reading.cursor);
                return self.save_observation(reading, false);
            }
            reconciled_active_pending = self.reconciled_active_run_pending(Some(started));
        }
        let now = crate::clock::now_ms();
        let run_boundary = matches!(
            &event,
            Some(LiveEvent::RunStarted(_) | LiveEvent::RunFinished(_))
        );
        if run_boundary {
            *self
                .last_activity_reconcile
                .lock()
                .expect("runner activity reconcile time poisoned") = None;
        }
        let unknown_run = event.is_none() && kind.is_some_and(|kind| kind.starts_with("run_"));
        if ((reading.busy == Some(false) && activity) || (unknown_run && named_run.is_none()))
            && self.claim_activity_reconcile()
        {
            reading = self.reconcile_activity().await?;
            tracing::info!(agent_id = %self.binding.agent_id, ?kind, busy = ?reading.busy,
                current_run = ?reading.current_run,
                "runner head showed activity while core had it idle; re-read its state from session.head");
        }
        if !run_boundary && !reconciled_active_pending {
            if let Some(run_id) = named_run.filter(|run| {
                !finished(&reading, run)
                    && !covered(&reading, run)
                    && reconciled_terminal_run.as_deref() != Some(*run)
            }) {
                if reading.busy != Some(true) {
                    reading.busy = Some(true);
                    reading.observed_at_ms = Some(now);
                }
                // Only an explicit start may replace a known running identity. An
                // unrecognized event can name an older run without ending the current one.
                if reading.current_run.is_none() || kind == Some("run_started") {
                    reading.current_run = Some(run_id.to_owned());
                }
            }
        }
        match event {
            Some(LiveEvent::RunStarted(started)) => {
                self.observe_catalog_start(&mut reading, &started.run_id, now)
                    .await?;
                self.retire_account_wait(&mut reading, &started.run_id)?;
                self.retire_restart_prompt(&mut reading, &started.run_id)?;
                self.retire_safety_note(&mut reading, &started.run_id)?;
                reading.latest_started_run = Some(started.run_id.clone());
                if reading
                    .paused_run
                    .as_ref()
                    .is_some_and(|pause| pause.paused_run_id().is_some())
                {
                    reading.observe_pause(None, now);
                }
                reading.busy = Some(true);
                reading.current_run = Some(started.run_id);
                reading.observed_at_ms = Some(now);
            }
            Some(LiveEvent::RunPaused(paused))
                if !reconciled_active_pending
                    && reading.current_run.as_deref() == Some(&paused.run_id)
                    && !finished(&reading, &paused.run_id)
                    && !covered(&reading, &paused.run_id)
                    && reconciled_terminal_run.as_deref() != Some(&paused.run_id) =>
            {
                let pause = activity_reconcile::pause_reading(
                    &reading,
                    &paused.run_id,
                    Some(&paused.reason),
                    paused.awaits.as_ref(),
                    paused.resume_not_before_ms,
                    now,
                );
                reading.observe_pause(Some(pause), now);
            }
            Some(LiveEvent::RunFinished(ended)) => {
                if reading
                    .paused_run
                    .as_ref()
                    .is_some_and(|pause| pause.paused_run_id() == Some(ended.run_id.as_str()))
                {
                    reading.observe_pause(None, now);
                }
                if runtime.catalog_policy.as_ref().is_some_and(|policy| {
                    policy.observes_run_code(
                        raw_event.and_then(|event| event["error"]["provider_code"].as_str()),
                    )
                }) {
                    self.note_unverified_catalog_stop(&reading, &ended.run_id, now)?;
                }
                // A runner can start the next queued turn before publishing the
                // previous turn's finish. Its delayed result still needs turn-end
                // effects, but cannot mark the newer run idle.
                if !reconciled_active_pending
                    && !turn_failures::matches_recorded_turn(&reading, &ended.run_id)
                    && reading
                        .current_run
                        .as_deref()
                        .is_none_or(|run| run == ended.run_id)
                {
                    reading.last_turn_end_ms = Some(now);
                    reading.busy = Some(false);
                    reading.current_run = None;
                    reading.observed_at_ms = Some(now);
                }
                // Result reads may fail during a runner restart. Keep the activity reading,
                // but do not acknowledge this control until its turn-end effects are done.
                self.save_observation(reading.clone(), true)?;
                if let (Some(busy), Some(at)) = (reading.busy, reading.observed_at_ms) {
                    runtime.observe_runner_head_activity(&self.binding.native_session, busy, at);
                }
                if reading.last_finished_run.as_deref() != Some(&ended.run_id) {
                    let pauses: &[Duration] = if reading.cursor.is_none() {
                        &FIRST_RESULT_PAUSES
                    } else {
                        &[]
                    };
                    let mut pauses = pauses.iter();
                    let settled = loop {
                        match self
                            .finished_run_result(&ended.run_id, frame.cursor.as_ref())
                            .await
                        {
                            Ok(settled) => break settled,
                            Err(error) => match pauses.next() {
                                Some(pause) => tokio::time::sleep(*pause).await,
                                None => return Err(error),
                            },
                        }
                    };
                    match settled {
                        FinishedRunResult::Settled(reason) => {
                            // Logged once: the boundary is recorded below and
                            // the cursor moves past it, so it is not seen again.
                            tracing::warn!(agent_id = %self.binding.agent_id,
                                run_id = %ended.run_id, %reason, "finished run settled without its result; the head's stream moves past it");
                        }
                        FinishedRunResult::Ready(result) => {
                            if !runtime
                                .store
                                .record_runner_head_observation(&self.binding, &reading)
                                .map_err(|e| e.to_string())?
                            {
                                return Err("runner head binding changed".into());
                            }
                            self.apply_stream_turn_end(
                                &runtime,
                                &mut reading,
                                &ended.run_id,
                                &result,
                                frame.cursor.as_ref(),
                                now,
                            )
                            .await?;
                            self.stream_turn_end_after_restart(&mut reading, &result.result, now)
                                .await?;
                        }
                    }
                    if let Some(previous) = reading.last_finished_run.replace(ended.run_id) {
                        reading.recent_finished_runs.push(previous);
                        let excess = reading.recent_finished_runs.len().saturating_sub(8);
                        reading.recent_finished_runs.drain(..excess);
                    }
                }
            }
            _ => {}
        }
        reading.cursor = frame.cursor.map(Value::Object).or(reading.cursor);
        self.save_observation(reading.clone(), run_boundary)?;
        if run_boundary && kind == Some("run_started") {
            scope_parking::wake_if_ready(&runtime.store, &self.binding.agent_id);
        }
        if let (Some(busy), Some(at)) = (reading.busy, reading.observed_at_ms) {
            runtime.observe_runner_head_activity(&self.binding.native_session, busy, at);
        }
        if (run_boundary
            || kind == Some("run_paused")
            || crate::inbox::runner_wake::is_tool_boundary(kind))
            && !self.is_window_canary()?
        {
            runtime
                .inbox
                .runner_head_inbox_boundary(&self.binding.agent_id);
        }
        Ok(())
    }
}

impl Drop for RunnerHeadSubscription {
    fn drop(&mut self) {
        // Keep the store alive independently of the runtime during shutdown.
        if self.flush_observation(true).is_err() {
            eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: couldn't save a runner head's stream position; it resumes from the last saved one");
        }
    }
}

#[async_trait]
impl crate::inbox::runner_head::RunnerHeadSender for RuntimeRunnerHeadSender {
    fn request_head_refresh(
        &self,
        binding: &prefrontal_core_store::runner_head::RunnerHeadSubscriptionBinding,
    ) {
        self.0
            .subscription_hub()
            .request_head_refresh(&subscription_key_for(binding));
    }

    async fn write_wake(&self, bytes: &[u8]) {
        let ctx = &self.0.core_ctx;
        crate::inbox::wake::write(&ctx.connection_file, &ctx.catalog_consumer, bytes).await;
    }
    async fn send(&self, agent_id: &str, request: Value) -> Result<Value, ErrorBody> {
        self.0.runner_head_send(agent_id, request).await
    }
    async fn send_with_context(
        &self,
        agent_id: &str,
        request: Value,
        refused_plan: &mut Option<prefrontal_core_store::runner_head::CreatingPlan>,
    ) -> Result<Value, ErrorBody> {
        self.0
            .runner_head_send_with_context(agent_id, request, refused_plan)
            .await
    }

    async fn send_catalog_inbox(
        &self,
        agent_id: &str,
        request: Value,
        refused_plan: &mut Option<prefrontal_core_store::runner_head::CreatingPlan>,
        catalog_send_error: &mut bool,
    ) -> Result<Value, ErrorBody> {
        self.0
            .runner_head_send_catalog_inbox(
                agent_id,
                request,
                refused_plan,
                catalog_send_error,
                false,
            )
            .await
    }

    async fn repeat_catalog_send(
        &self,
        agent_id: &str,
        request: Value,
        catalog_send_error: &mut bool,
    ) -> Result<Value, ErrorBody> {
        self.0
            .runner_head_send_catalog_inbox(agent_id, request, &mut None, catalog_send_error, true)
            .await
    }
    async fn supports_attachments(&self, agent_id: &str) -> Result<bool, ErrorBody> {
        let binding = self
            .0
            .store
            .runner_head_route(agent_id)
            .map_err(|error| refuse("runner_head_store", error.to_string()))?
            .ok_or_else(|| refuse("runner_head_not_adopted", "This agent isn't running on a runner yet, so its host's file support can't be checked."))?;
        let describe = check_runner_head_describe(
            &binding.runner_module,
            self.describe_route(&binding).await,
        )?;
        Ok(declares_group(
            &describe,
            cortexkit_role_llm_runner::capabilities::ATTACHMENTS,
        ))
    }

    async fn queued_status(&self, agent: &str, send_id: &str) -> Result<Option<Value>, ErrorBody> {
        crate::bus::broca_run_events::read_as(
            "head_delivery",
            self.queue_control(
                agent,
                cortexkit_role_llm_runner::ops::SESSION_SEND_STATUS,
                json!({"send_id":send_id}),
            ),
        )
        .await
    }

    async fn run_result(&self, agent: &str, run_id: &str) -> Result<Value, ErrorBody> {
        self.queue_control(
            agent,
            cortexkit_role_llm_runner::ops::RUN_RESULT,
            json!({"run_id":run_id}),
        )
        .await?
        .ok_or_else(|| ErrorBody::new("run_result_unavailable", "run result unavailable"))
    }

    async fn run_status(&self, agent: &str, run_id: &str) -> Result<Option<Value>, ErrorBody> {
        crate::bus::broca_run_events::read_as(
            "head_delivery",
            self.queue_control(
                agent,
                cortexkit_role_llm_runner::ops::RUN_STATUS,
                json!({"run_id":run_id}),
            ),
        )
        .await
    }

    async fn retract(
        &self,
        agent: &str,
        submission: &str,
        _send_id: &str,
    ) -> Result<Value, ErrorBody> {
        self.queue_control(
            agent,
            cortexkit_role_llm_runner::ops::SESSION_RETRACT,
            json!({"submission_id":submission}),
        )
        .await?
        .ok_or_else(|| {
            refuse(
                crate::inbox::runner_head::RETRACT_UNAVAILABLE,
                "the agent's runner does not declare retract, so a queued send cannot be retracted",
            )
        })
    }

    async fn upload(
        &self,
        agent_id: &str,
        method: &str,
        request: Value,
    ) -> Result<Value, ErrorBody> {
        let binding = self
            .0
            .store
            .runner_head_binding(agent_id)
            .map_err(|error| refuse("runner_head_store", format!("{error}")))?
            .ok_or_else(|| {
                refuse(
                    "runner_head_not_adopted",
                    "This agent isn't on a runner, so the photo couldn't be uploaded.",
                )
            })?;
        let (port, _) = self
            .0
            .runner_head_port(
                agent_id,
                &binding.harness,
                &binding.native_session,
                Path::new(&binding.project_root),
                &binding.runner_module,
            )
            .await?;
        port.call(method, request).await
    }
}

#[async_trait]
impl crate::runner_head_status::RunnerHeadCapabilitySource for RuntimeRunnerHeadSender {
    async fn describe(
        &self,
        binding: &prefrontal_core_store::runner_head::RunnerHeadBinding,
    ) -> Result<Value, ErrorBody> {
        self.describe_route(&binding.into()).await
    }
}

impl RuntimeRunnerHeadSender {
    async fn describe_route(
        &self,
        binding: &prefrontal_core_store::runner_head::RunnerHeadSubscriptionBinding,
    ) -> Result<Value, ErrorBody> {
        let (mut port, _) = self
            .0
            .runner_head_port(
                &binding.agent_id,
                &binding.harness,
                &binding.native_session,
                Path::new(&binding.project_root),
                &binding.runner_module,
            )
            .await?;
        port.describe().await
    }
}

impl crate::subscription_hub::HeadSubscriptionStream for RunnerHeadSubscription {
    fn cursor(&self) -> Result<Option<Value>, String> {
        Ok(self
            .observation
            .lock()
            .expect("runner head observation poisoned")
            .latest
            .cursor
            .clone())
    }

    fn set_eligible(&self, eligible: bool) {
        self.eligible
            .store(eligible, std::sync::atomic::Ordering::Release);
    }

    fn flush(&self, force: bool) -> Result<(), String> {
        self.flush_observation(force)
    }

    fn forget_cursor(&self) -> Result<(), String> {
        let forgotten = self
            .observation
            .lock()
            .expect("runner head observation poisoned")
            .latest
            .cursor
            .take();
        if forgotten.is_some() {
            tracing::warn!(agent_id = %self.binding.agent_id, cursor = ?forgotten,
                "The runner no longer holds this head's stream position; following it live from now, so runs that ended in between aren't replayed");
        }
        self.flush_observation(true)
    }

    fn read_access_refused(&self) {
        self.read_access.refused();
        self.observation
            .lock()
            .expect("runner head observation poisoned")
            .latest
            .cursor = None;
        if let Err(error) = self.flush_observation(true) {
            tracing::error!(agent_id = %self.binding.agent_id, %error,
                "Couldn't persist the runner head cursor reset after losing read access");
        }
    }

    fn read_access_succeeded(&self) {
        self.read_access.succeeded();
    }

    fn request_head_refresh(&self) {
        if !self
            .refreshing_head
            .swap(true, std::sync::atomic::Ordering::AcqRel)
        {
            self.head_refresh.notify_one();
        }
    }

    fn head_refresh_requested(&self) -> crate::subscription_hub::SubscriptionFuture<'_> {
        Box::pin(self.head_refresh.notified())
    }

    fn refresh_head(&self) -> crate::subscription_hub::SubscriptionFuture<'_> {
        Box::pin(async {
            struct ReleaseRefresh<'a>(&'a std::sync::atomic::AtomicBool);
            impl Drop for ReleaseRefresh<'_> {
                fn drop(&mut self) {
                    self.0.store(false, std::sync::atomic::Ordering::Release);
                }
            }

            // A connection change can cancel the read after consuming its permit.
            let _release = ReleaseRefresh(&self.refreshing_head);
            self.refresh_paused_head().await;
        })
    }

    fn scope_retry_wake(&self) -> crate::subscription_hub::SubscriptionFuture<'_> {
        self.wake_on_scope_rebind()
    }

    fn flush_after(&self) -> Option<Duration> {
        let state = self
            .observation
            .lock()
            .expect("runner head observation poisoned");
        (state.latest != state.persisted).then(|| {
            state.last_write.map_or(Duration::ZERO, |at| {
                state.save_interval().saturating_sub(at.elapsed())
            })
        })
    }

    fn open<'a>(
        &'a self,
        cursor: Option<Value>,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<crate::llm_runner_consumer::DrainedSubscription, ErrorBody>,
                > + Send
                + 'a,
        >,
    > {
        Box::pin(async move {
            let cursor = if self.read_access.wait().await {
                None
            } else {
                cursor
            };
            let check_head = cursor.is_none() || self.has_paused_run();
            // Subscribe first so a run ending during the head read remains queued on the stream.
            let subscription = self
                .port
                .subscribe(cursor.unwrap_or_else(|| json!("live")))
                .await?;
            if check_head {
                if let Err(error) = self.reconcile_activity().await {
                    tracing::warn!(agent_id = %self.binding.agent_id, %error,
                        "Couldn't read a runner head's state after subscribing; its busy or idle state stays unknown until the stream reports a run");
                }
            }
            Ok(subscription)
        })
    }

    fn ingest<'a>(
        &'a self,
        frame: cortexkit_role_llm_runner::subscribe::SubscribeEvent,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), String>> + Send + 'a>> {
        Box::pin(self.consume(frame))
    }
}

impl crate::subscription_hub::SubscriptionConsumer for RunnerHeadSubscription {
    fn head_stream(&self) -> Option<&dyn crate::subscription_hub::HeadSubscriptionStream> {
        Some(self)
    }

    fn subscription_context(
        &self,
        _: &str,
    ) -> crate::subscription_hub::SubscriptionEligibility<
        crate::subscription_hub::SubscriptionContext,
    > {
        use crate::subscription_hub::{SubscriptionContext, SubscriptionEligibility};
        if !self.eligible.load(std::sync::atomic::Ordering::Acquire)
            || self.runtime.strong_count() == 0
        {
            return SubscriptionEligibility::Ineligible;
        }
        SubscriptionEligibility::Ready(SubscriptionContext {
            project_root: self.binding.project_root.clone().into(),
            abort_initiated: false,
        })
    }

    fn consume_display(&self, _: &str, _: crate::llm_runner_consumer::LlmRunnerDisplayEvent) {}
    fn flush_display(&self, _: &str) {}
    fn reconcile_run<'a>(
        &'a self,
        _: &'a str,
        _: &'a crate::llm_runner_consumer::LlmRunnerSubscriptionEvent,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = bool> + Send + 'a>> {
        Box::pin(async { true })
    }
    fn observe_run(
        &self,
        _: &str,
        _: Option<&str>,
        _: prefrontal_core::harness::HarnessRunObservation,
    ) {
    }
    fn record_usage<'a>(
        &'a self,
        _: &'a str,
        _: Option<&'a str>,
        _: crate::llm_runner_consumer::BrocaUsage,
    ) -> crate::subscription_hub::SubscriptionFuture<'a> {
        Box::pin(async {})
    }
    fn ingest_canonical<'a>(
        &'a self,
        _: prefrontal_core::manager::canonical::CanonicalEvent,
    ) -> crate::subscription_hub::SubscriptionFuture<'a> {
        Box::pin(async {})
    }
    fn reattach_display(&self, _: &str) {}
}

#[cfg(test)]
#[tokio::test]
async fn step_events_runner_head_describe_cache() {
    let [before, after] =
        crate::runtime_tests::runner::llm_runner_consumer_broca_describe_step_events::pair();
    let cache = RunnerHeadDescribeCache::default();
    assert_eq!(
        cache
            .get_or_try_init(async { Ok(before.clone()) })
            .await
            .unwrap(),
        before
    );
    assert_eq!(
        cache
            .get_or_try_init(async { panic!("cached describe must not probe") })
            .await
            .unwrap(),
        before,
    );
    cache.clear().await;
    assert_eq!(
        cache
            .get_or_try_init(async { Ok(after.clone()) })
            .await
            .unwrap(),
        after
    );
    assert_eq!(runner_capabilities(&before), runner_capabilities(&after));
    for group in [
        "live_events",
        "run_ops",
        "message_senders",
        "history_display",
        "history_list",
        "tag_read",
        "refresh_relaunch",
        "plan_notes",
    ] {
        assert_eq!(
            declares_group(&before, group),
            declares_group(&after, group),
            "observation {group}"
        );
    }
    assert_eq!(
        cache
            .get_or_try_init_typed(async { Err::<Value, _>("must use cache") })
            .await
            .unwrap(),
        after,
    );
}

#[cfg(test)]
mod observation_tests;

#[path = "runner_head_cache.rs"]
mod runner_head_cache;

pub mod window_check;
use runner_head_cache::{never_warm_probe_send, project_head_cache};
