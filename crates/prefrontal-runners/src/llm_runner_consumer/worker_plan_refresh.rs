//! Recompose worker plans between runs using the launch composition path.

use super::*;
use crate::fetch_plan::plan::{FetchPlan, PlanSpec, RunnerCapabilities, SessionKind};
use crate::flow_relay::FlowScopeDirectory;
use crate::mason_text::MasonPlanUnavailable;
use crate::runner_head_refresh::{tool_refetch, RefetchClaim};
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;

pub fn worker_compaction(
    files: &crate::core_config::AppliedSettings,
    root: &str,
) -> Result<bool, crate::op_error::ManagerOpError> {
    use crate::op_error::ManagerOpError;
    let config = files
        .latest(Some(Path::new(root)))
        .map_err(|refusal| ManagerOpError::invalid(refusal.message()))?;
    Ok(config
        .pointer("/workers/compaction")
        .and_then(Value::as_bool)
        .unwrap_or(true))
}

pub fn worker_catalog_params(
    store: &AlfonsoCoreStore,
    root: &str,
    kind: SessionKind,
    allow_paths: &Value,
) -> Value {
    let params = kind.aft_params();
    if kind != SessionKind::Worker {
        return params;
    }
    crate::remote_workspaces::worker_params_for_root(store, root, params, allow_paths)
}

pub async fn compose_session_until(
    store: &AlfonsoCoreStore,
    files: &crate::core_config::AppliedSettings,
    connection_file: &Path,
    catalog_consumer: &crate::catalog_follower::CatalogSlot,
    consumer: &LlmRunnerConsumer,
    cwd: &Path,
    role: &str,
    kind: SessionKind,
    model: Option<&crate::fetch_plan::plan::PlanModel>,
    refresh: bool,
    head_session_id: &str,
    allow_paths: &Value,
    worker_scope: Option<crate::flow_relay::HeadScope>,
    task: Option<&ManagerTaskRecord>,
    catalog_role: Option<&crate::persona::role::launch::CatalogRoleLaunch>,
    allow_compaction: bool,
    app_server_state: crate::fetch_plan::app_server::State,
    inherited: crate::inherited_capabilities::Inherited,
    deadline: tokio::time::Instant,
) -> Result<PlanSpec, MasonPlanUnavailable> {
    let root = crate::remote_workspaces::repository_for_task(cwd, task);
    let catalog_role = task.zip(catalog_role);
    if kind == SessionKind::Worker {
        files
            .ensure_root(Path::new(&root))
            .await
            .map_err(|refusal| MasonPlanUnavailable::Failed {
                cause: refusal.message(),
            })?;
    }
    let workers_compaction = kind == SessionKind::Worker
        && role == "mason"
        && allow_compaction
        && worker_compaction(files, &root).map_err(|error| MasonPlanUnavailable::Failed {
            cause: format!("worker_compaction_config_unavailable: {error:?}"),
        })?;
    let worker_params = worker_catalog_params(store, &root, kind, allow_paths);
    let no_write_paths = json!([]);
    let (head_scope, worker_params) = crate::fetch_plan::production::worker_preflight_context(
        if kind == SessionKind::Worker {
            allow_paths
        } else {
            &no_write_paths
        },
        worker_params,
        || store.resolve_head_scope(head_session_id),
    )
    .map_err(|error| MasonPlanUnavailable::HeadScopeUnavailable {
        cause: format!("allow_paths_requires_head_scope: {error:?}"),
    })?;
    consumer
        .require_plans_admission_for_worker()
        .await
        .map_err(|error| match error {
            PlansAdmissionError::NotAdvertised => MasonPlanUnavailable::plans_unadvertised(),
            PlansAdmissionError::RunnerUnavailable(cause) => {
                MasonPlanUnavailable::runner_unavailable(&cause)
            }
        })?;
    use cortexkit_role_llm_runner::capabilities as groups;
    let runner_capabilities = RunnerCapabilities {
        declares_user_commands: consumer
            .mode3_feature_advertised(groups::USER_COMMANDS)
            .await,
        // Composition resolves the separate compaction role from the daemon catalog.
        declares_compaction: false,
        declares_optional_tools: consumer.optional_tools_advertised().await,
        declares_system_text_default: consumer.system_text_default_advertised().await,
        declares_tool_upfront: consumer.tool_upfront_advertised().await,
        declares_app_readers: consumer.mode3_feature_advertised(groups::APP_READERS).await,
        declares_sender_succession: consumer
            .mode3_feature_advertised(groups::SENDER_SUCCESSION)
            .await,
        declares_delivery_order: consumer
            .mode3_feature_advertised(groups::DELIVERY_ORDER)
            .await,
        declares_template_datetime: consumer
            .mode3_feature_advertised(groups::TEMPLATE_DATETIME)
            .await,
        declares_rich_ui_stamp: consumer
            .mode3_feature_advertised(crate::fetch_plan::plan::RICH_UI_STAMP)
            .await,
        step_hooks: consumer.step_hooks_advertised().await,
        declares_pre_user_replace: consumer
            .mode3_feature_advertised(crate::fetch_plan::module_hooks::PRE_USER_REPLACE)
            .await,
        declares_hook_structured: consumer
            .mode3_feature_advertised(crate::fetch_plan::module_hooks::HOOK_STRUCTURED)
            .await,
        declares_call_yield: consumer.mode3_feature_advertised("call_yield").await,
        ..Default::default()
    };
    let read_modules =
        || crate::catalog_follower::read_daemon_catalog_modules(connection_file, catalog_consumer);
    let awaited = if kind == SessionKind::Worker {
        inherited.awaited()
    } else {
        Vec::new()
    };
    let modules = crate::fetch_plan::required::settled_modules(&awaited, deadline, read_modules)
        .await
        .map_err(|error| {
            MasonPlanUnavailable::from(crate::fetch_plan::production::ComposeError::Preflight(
                crate::fetch_plan::preflight::PreflightError::Transport {
                    module: "subc".into(),
                    stage: "catalog.list",
                    code: "catalog_unavailable".into(),
                    message: error.message,
                },
            ))
        })?;
    if let Some(unserved) = crate::fetch_plan::required::still_starting(&modules, &awaited) {
        return Err(MasonPlanUnavailable::CapabilityUnserved(unserved));
    }
    let machine_id = store
        .get_local_machine_binding()
        .ok()
        .flatten()
        .map(|binding| binding.machine_id)
        .unwrap_or_default();
    // Preflights run under a scope whenever one exists, so each provider sees
    // the folder and project the daemon stamps on it, never an unscoped route.
    // Write grants in allow_paths need the launching head's authority; any
    // other composition for an admitted worker runs under the worker's scope.
    let worker_harness = worker_scope.as_ref().map(|scope| scope.harness.clone());
    let scope = head_scope.or(worker_scope).map(Ok).unwrap_or_else(|| {
        store.resolve_head_scope(head_session_id).map_err(|error| {
            MasonPlanUnavailable::HeadScopeUnavailable {
                cause: format!("worker_preflight_requires_head_scope: {error:?}"),
            }
        })
    })?;
    let hook_policy =
        crate::fetch_plan::module_hooks::policy::read(store, connection_file, &modules)
            .await
            .map_err(|error| MasonPlanUnavailable::Transient {
                cause: format!("module_hook_permissions_unavailable: {}", error.message),
            })?;
    let preflighter =
        crate::fetch_plan::production::head_preflighter(connection_file, &machine_id, scope)
            .with_hook_policy(hook_policy)
            .with_runner(&consumer.runner_name(), consumer.declared_groups().await)
            .with_app_server_state(app_server_state)
            .with_required_capabilities(inherited.without_tools(&modules));
    if let Some((task, catalog_role)) = catalog_role {
        let preflighter = match model {
            Some(model) => preflighter.with_catalog_model(model.clone()),
            None => preflighter,
        };
        let params = worker_params.as_object().cloned().unwrap_or_default();
        let mut spec = tokio::time::timeout_at(
            deadline,
            crate::heap_future::heap_future(|| {
                crate::fetch_plan::catalog_mason::compose(
                    &preflighter,
                    &modules,
                    cwd,
                    &params,
                    runner_capabilities,
                    catalog_role,
                    refresh,
                )
            }),
        )
        .await
        .map_err(|_| MasonPlanUnavailable::Transient {
            cause:
                "the tool lists for the catalog mason role didn't arrive before the launch deadline"
                    .into(),
        })??;
        if workers_compaction {
            let runner = consumer.runner_name();
            spec = crate::heap_future::heap_future(|| {
                crate::fetch_plan::catalog_compaction::add(
                    &preflighter,
                    &modules,
                    &runner,
                    cwd,
                    refresh,
                    deadline,
                    &spec,
                    &task.background_task_id,
                )
            })
            .await
            .map_err(MasonPlanUnavailable::from)?;
        }
        crate::heap_future::heap_future(|| {
            crate::fetch_plan::production::add_catalog_worker_hooks(
                &preflighter,
                &modules,
                cwd,
                &mut spec,
                refresh,
                deadline,
            )
        })
        .await
        .map_err(MasonPlanUnavailable::from)?;
        if let Some(harness) = worker_harness {
            let description = consumer
                .role_description_result(consumer.connection_epoch())
                .await
                .map_err(|cause| MasonPlanUnavailable::Failed { cause })?;
            spec.system_text_facts
                .set_harness(&consumer.runner_name(), &harness, &description)
                .map_err(|error| MasonPlanUnavailable::Failed {
                    cause: error.to_string(),
                })?;
        }
        let submit_tool = crate::work_run_state::parse_llm_runner_run_state(task).mason_submit_tool;
        let submit_tool = match submit_tool {
            Some(offered) => offered,
            None => consumer.submit_tool_advertised().await,
        } && !crate::finalization_contract::mason_legacy_result_required(task);
        crate::mason_text::preflight_catalog_mason_text(
            task,
            catalog_role,
            model,
            submit_tool,
            &mut spec,
        )
        .map_err(MasonPlanUnavailable::CatalogRole)?;
        return Ok(spec);
    }
    // A worker's first send runs beneath this composition; keep the composer's
    // large future out of this frame.
    let runner_name = consumer.runner_name();
    let result = crate::heap_future::heap_future(|| {
        compose_worker_spec(
            &runner_name,
            preflighter,
            &modules,
            cwd,
            kind,
            role,
            model,
            runner_capabilities,
            refresh,
            worker_params,
            workers_compaction,
            deadline,
        )
    })
    .await;
    let mut spec = result.map_err(MasonPlanUnavailable::from)?;
    if !spec.system_text_facts.is_empty() {
        if let Some(harness) = worker_harness {
            let describe = consumer
                .role_description_result(consumer.connection_epoch())
                .await
                .map_err(|cause| MasonPlanUnavailable::Failed { cause })?;
            spec.system_text_facts
                .set_harness(&consumer.runner_name(), &harness, &describe)
                .map_err(|error| MasonPlanUnavailable::Failed {
                    cause: error.to_string(),
                })?;
        }
    }
    Ok(spec)
}

async fn compose_worker_spec<P: crate::fetch_plan::preflight::PreflightPort>(
    runner: &str,
    preflighter: crate::fetch_plan::preflight::Preflighter<P>,
    modules: &[Value],
    cwd: &Path,
    kind: SessionKind,
    role: &str,
    model: Option<&crate::fetch_plan::plan::PlanModel>,
    capabilities: RunnerCapabilities,
    refresh: bool,
    params: Value,
    compaction: bool,
    deadline: tokio::time::Instant,
) -> Result<PlanSpec, crate::fetch_plan::production::ComposeError> {
    let preflighter = match model {
        Some(model) => preflighter.with_catalog_model(model.clone()),
        None => preflighter,
    };
    crate::fetch_plan::production::compose_session_with_worker_params_until(
        runner,
        &preflighter,
        modules,
        cwd,
        kind,
        crate::fetch_plan::plan::worker_role_item(role),
        capabilities,
        refresh,
        Some(params),
        compaction,
        None,
        deadline,
    )
    .await
}

#[async_trait::async_trait]
pub trait WorkerPlanComposer: Send + Sync {
    async fn compose(
        &self,
        task: &ManagerTaskRecord,
        root: &Path,
        scope: Option<&subc_client_rs::ScopeSelector>,
    ) -> Result<FetchPlan, String>;

    fn log(&self, line: &str) {
        eprintln!("{line}");
    }
}

pub struct LaunchComposer {
    pub persona: Arc<crate::persona_service::PersonaService>,
    pub store: Arc<AlfonsoCoreStore>,
    pub files: Arc<crate::core_config::AppliedSettings>,
    pub consumer: Arc<LlmRunnerConsumer>,
    pub connection_file: PathBuf,
    pub catalog_consumer: crate::catalog_follower::CatalogSlot,
}

impl LlmRunnerEffectExecutor {
    pub fn with_worker_plan_refresh(
        mut self,
        connection_file: PathBuf,
        catalog_consumer: crate::catalog_follower::CatalogSlot,
        files: Arc<crate::core_config::AppliedSettings>,
        persona: Arc<crate::persona_service::PersonaService>,
    ) -> Self {
        self.worker_plan_composer = Some(Arc::new(LaunchComposer {
            store: Arc::clone(&self.store),
            files,
            consumer: Arc::clone(&self.consumer),
            connection_file,
            catalog_consumer,
            persona,
        }));
        self
    }
}

fn launch_plan<'a>(state: &'a LlmRunnerRunState, send_id: &str) -> Option<&'a Value> {
    state
        .send_requests
        .get(send_id)
        .or_else(|| {
            state
                .run_sends
                .values()
                .find(|send| send.send_id == send_id)
        })
        .or_else(|| {
            state
                .last_send
                .as_ref()
                .filter(|send| send.send_id == send_id)
        })?
        .request
        .get("plan")
}

fn recorded_worker_plan(state: &LlmRunnerRunState) -> Option<&Value> {
    let record = state.plan.as_ref()?;
    let plan = state
        .refreshed_plan
        .as_ref()
        .or_else(|| launch_plan(state, &record.send_id));
    plan.filter(|plan| {
        crate::fetch_plan::plan::plan_identity(plan).ok().as_ref() == Some(&record.identity)
    })
}

fn compaction_provider(plan: &Value) -> Option<&str> {
    plan.pointer("/compaction_item/provider")?.as_str()
}

fn app_server_state(
    state: &LlmRunnerRunState,
    plan: Option<&Value>,
) -> crate::fetch_plan::app_server::State {
    let Some(plan) = plan else {
        return Default::default();
    };
    state
        .plan_app_server_state
        .clone()
        .unwrap_or_else(|| crate::fetch_plan::app_server::State::from_plan(plan))
        .for_plan(plan)
}

#[async_trait::async_trait]
impl WorkerPlanComposer for LaunchComposer {
    async fn compose(
        &self,
        task: &ManagerTaskRecord,
        root: &Path,
        scope: Option<&subc_client_rs::ScopeSelector>,
    ) -> Result<FetchPlan, String> {
        let role =
            crate::work_run_state::task_workload(task).unwrap_or_else(|| "sidekick.gather".into());
        let kind = if role == "mason" {
            SessionKind::Worker
        } else {
            SessionKind::ReadOnlyWorker
        };
        // Every managed worker, including readers, recomposes under its task scope.
        let worker_scope = crate::mason_text::worker_preflight_scope(&self.store, task, root)
            .await
            .map_err(|error| format!("{error:?}"))?;
        let caller_scope =
            scope.ok_or("worker_preflight_scope_unavailable: refresh caller has no scope")?;
        if caller_scope.scope_ref != worker_scope.scope_ref
            || caller_scope.scope_epoch != Some(worker_scope.scope_epoch)
        {
            return Err(
                "worker_preflight_scope_unavailable: refresh caller's task scope epoch changed"
                    .into(),
            );
        }
        let model = crate::fetch_plan::system_text_facts::worker_model(
            task.model_json.as_deref(),
            &Value::Null,
        );
        let catalog_role = crate::mason_text::catalog_mason_launch(&self.persona, task)
            .map_err(|error| format!("{}: {}", error.code, error.message))?;
        let state = parse_run_state(task);
        let previous = recorded_worker_plan(&state);
        let head_session = task.parent_session_id.as_deref().unwrap_or_default();
        let inherited = crate::inherited_capabilities::Inherited::read(
            &self.store,
            &self.persona,
            Some(task),
            head_session,
            Some(previous.unwrap_or(&Value::Null)),
        )
        .map_err(|error| format!("{error:?}"))?;
        let spec = compose_session_until(
            &self.store,
            &self.files,
            &self.connection_file,
            &self.catalog_consumer,
            &self.consumer,
            root,
            &role,
            kind,
            model.as_ref(),
            true,
            head_session,
            &crate::work_allow_paths::recorded_list(task).unwrap_or_else(|| json!([])),
            Some(worker_scope),
            Some(task),
            catalog_role.as_ref(),
            previous.and_then(compaction_provider).is_some(),
            app_server_state(&state, previous),
            inherited,
            crate::fetch_plan::production::launch_preflight_deadline(),
        )
        .await
        .map_err(|error| format!("{error:?}"))?;
        crate::fetch_plan::plan::check_broca_forwarding(&spec)
            .and_then(|()| crate::fetch_plan::plan::build_plan(&spec))
            .and_then(|mut plan| {
                spec.system_text_facts.decorate(&mut plan, model.as_ref())?;
                Ok(plan)
            })
            .map_err(|error| error.to_string())
    }
}

struct WorkerRefreshPort<'a> {
    consumer: &'a LlmRunnerConsumer,
    root: &'a Path,
    session: &'a str,
    scope: Option<&'a subc_client_rs::ScopeSelector>,
}

#[async_trait::async_trait]
impl crate::runner_head::RunnerHeadPort for WorkerRefreshPort<'_> {
    async fn call(&self, method: &str, params: Value) -> Result<Value, subc_protocol::ErrorBody> {
        let bytes = self
            .consumer
            .send_call(self.root, self.session, self.scope, method, params)
            .await
            .map_err(|error| crate::runner_head::call_error(method, error))?;
        cortexkit_role_llm_runner::wire::read_reply::<Value>(&bytes).map_err(|error| {
            subc_protocol::ErrorBody::new("runner_head_reply_invalid", error.to_string())
        })
    }
}

/// Whether core refreshes an idle worker's plan before a new run. After a
/// refresh, Broca's baseline keeps describing the session's prefix at its top
/// level and reports the applied plan under `effective` (Broca 0.3.296 and
/// later). Core checks the refreshed plan against `effective`, never against
/// the prefix: see `record_plan_baseline`. Turning this off makes a revived
/// worker keep its launch-time tools.
const WORKER_PLAN_REFRESH: bool = true;

fn failure_line(task: &str, error: &subc_protocol::ErrorBody) -> String {
    format!(
        "[{PREFRONTAL_MODULE_ID}] worker plan refresh task={} code={} reason={}; continuing worker send",
        task.escape_debug(),
        error.code.escape_debug(),
        error.message.escape_debug(),
    )
}

fn fingerprints_changed(
    old: &crate::fetch_plan::provider::CatalogFingerprints,
    new: &crate::fetch_plan::provider::CatalogFingerprints,
) -> bool {
    crate::fetch_plan::provider::catalog_fingerprints_changed(old, new)
}

const REFETCH_SKIP_LOG_INTERVAL: Duration = Duration::from_secs(60);

#[derive(Default)]
struct RefetchSkipLog(HashMap<(String, String), Instant>);
prefrontal_core::held_bytes!(entries(0) RefetchSkipLog { 0 });

impl RefetchSkipLog {
    fn admit(&mut self, session: &str, reason: &str, now: Instant) -> bool {
        self.0
            .retain(|_, last| now.saturating_duration_since(*last) < REFETCH_SKIP_LOG_INTERVAL);
        if let std::collections::hash_map::Entry::Vacant(entry) =
            self.0.entry((session.to_owned(), reason.to_owned()))
        {
            entry.insert(now);
            return true;
        }
        false
    }
}

pub fn log_worker_tool_refetch_skip(session: &str, provider: &str, reason: &str) {
    static LOGGED: std::sync::LazyLock<std::sync::Mutex<RefetchSkipLog>> =
        std::sync::LazyLock::new(|| {
            prefrontal_core::held_memory::lazy("plan.refetch_skip_log", &LOGGED)
        });
    if LOGGED
        .lock()
        .expect("worker refetch skip log poisoned")
        .admit(session, reason, Instant::now())
    {
        eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: worker tool refetch skipped session={session:?} provider={provider:?} reason={reason:?}: the worker keeps its old tool definitions, so calls to a changed tool stay refused until a later refetch goes through");
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RefetchedPins {
    session: String,
    providers: BTreeMap<String, BTreeMap<String, String>>,
}

pub enum RefetchTrigger<'a> {
    Event(&'a cortexkit_role_llm_runner::live::ToolChanged),
    Fleet {
        connection_file: &'a Path,
        catalogs: &'a tool_refetch::FleetCatalogs,
    },
}

impl LlmRunnerEffectExecutor {
    pub async fn refetch_worker_tool_provider(
        &self,
        task_id: &str,
        session: &str,
        provider: &str,
        placement: &prefrontal_core::manager::substrate::WorkerPlacement,
        claim: RefetchClaim,
        trigger: RefetchTrigger<'_>,
    ) -> Result<tool_refetch::Pass, subc_protocol::ErrorBody> {
        use subc_protocol::ErrorBody;
        use tool_refetch::{Pass, Skip};
        let lock = task_run_state_lock(&self.run_state_locks, task_id).await;
        let _guard = lock.lock().await;
        let Some(task) = self.current_worker_refetch_task(task_id, session, placement)? else {
            return Ok(Pass::Skipped(Skip::BindingChanged));
        };
        let description = self
            .consumer
            .role_description_result(self.consumer.connection_epoch())
            .await
            .map_err(|error| {
                ErrorBody::new(
                    "role_description_unavailable",
                    format!("Couldn't read the runner's capabilities, so the worker's tools weren't refetched: {error}"),
                )
            })?;
        if !mode3_capability_advertised(
            &description,
            cortexkit_role_llm_runner::capabilities::TOOL_VERSIONS,
        ) {
            return Ok(Pass::Skipped(Skip::Unsupported));
        }
        let mut state = crate::work_run_state::decode_run_state(task.substrate_run_json.as_deref())
            .unwrap_or_default();
        if let RefetchTrigger::Event(change) = &trigger {
            if state
                .worker_refetched_pins
                .as_ref()
                .filter(|pins| pins.session == session)
                .and_then(|pins| pins.providers.get(provider))
                .and_then(|tools| tools.get(&change.tool))
                == Some(&change.current)
            {
                return Ok(Pass::Skipped(Skip::AlreadyCurrentPin));
            }
        }
        let last = state.last_send.as_ref();
        let plan = state
            .refreshed_plan
            .as_ref()
            .and_then(Value::as_object)
            // Follow-ups inherit the plan and can replace last_send without carrying it.
            .or_else(|| {
                let record = state.plan.as_ref()?;
                launch_plan(&state, &record.send_id).and_then(Value::as_object)
            })
            .or_else(|| {
                last.and_then(|send| send.request.get("plan"))
                    .and_then(Value::as_object)
            })
            .or_else(|| {
                state
                    .session_send_frame
                    .as_ref()
                    .and_then(|frame| frame.repeated.get("plan"))
                    .and_then(Value::as_object)
            })
            .cloned();
        let Some(mut plan) = plan else {
            return Err(ErrorBody::new(
                "worker_plan_missing",
                "This worker has no saved plan, so there is nothing to refetch.",
            ));
        };
        let root = last
            .and_then(|send| send.project_root.clone())
            .unwrap_or_else(|| task_project_root(&self.default_project_root, &task));
        let fleet_digest = if let RefetchTrigger::Fleet {
            connection_file,
            catalogs,
        } = trigger
        {
            let Some(item) = plan
                .get("tool_items")
                .and_then(Value::as_array)
                .and_then(|items| items.iter().find(|item| item["provider"] == provider))
            else {
                return Ok(Pass::Skipped(Skip::ProviderNotInPlan));
            };
            let row = self
                .store
                .session_scope_for_task(task_id)
                .map_err(|error| ErrorBody::new("store_error", error.to_string()))?;
            if let Some(row) = &row {
                if row.removed_at.is_some() {
                    return Ok(Pass::Skipped(Skip::Parked));
                }
                if row.native_session() != Some(session) {
                    return Ok(Pass::Skipped(Skip::BindingChanged));
                }
            }
            let scope = crate::mason_text::worker_preflight_scope(
                &self.store,
                &task,
                &root,
            )
            .await
            .map_err(|error| {
                ErrorBody::new(
                    "worker_tool_refetch_scope_unavailable",
                    format!("Couldn't open the worker's scope, so its tools weren't refetched: {error:?}"),
                )
            })?;
            if !row.is_some_and(|row| {
                row.scope_ref == scope.scope_ref && row.scope_epoch == scope.scope_epoch
            }) {
                return Ok(Pass::Skipped(Skip::BindingChanged));
            }
            let digest =
                tool_refetch::scoped_catalog_digest(connection_file, scope, &root, provider, item)
                    .await?;
            if catalogs.already_refreshed(&claim, &digest) {
                return Ok(Pass::Skipped(Skip::AlreadyRefreshed));
            }
            Some((catalogs, digest))
        } else {
            None
        };
        worker_cache::fit_reused_plan(&root, &mut plan, &description).await?;
        let recorded_scope = last
            .and_then(|send| send.scope.as_ref())
            .or(state.session_send_scope.as_ref());
        let scope = self
            .frozen_send_scope(recorded_scope, false, &task)
            .await
            .map_err(|error| ErrorBody::new("worker_tool_refetch_scope_unavailable", error))?;
        if self
            .current_worker_refetch_task(task_id, session, placement)?
            .is_none()
        {
            return Ok(Pass::Skipped(Skip::BindingChanged));
        }
        state.plan_refresh_generation += 1;
        self.update_run_state(task_id, state.clone())
            .map_err(|error| ErrorBody::new("store_error", error.to_string()))?;
        let port = WorkerRefreshPort {
            consumer: &self.consumer,
            root: &root,
            session,
            scope: scope.as_ref(),
        };
        let generation = state.plan_refresh_generation;
        let uses_tool_waits = worker_cache::plan_uses_tool_waits(&plan);
        let mut result = send_worker_tool_refetch(&port, provider, generation, plan.clone()).await;
        if uses_tool_waits
            && result
                .as_ref()
                .is_err_and(|error| worker_cache::cache_refused(error, "plan.cache"))
        {
            if let Ok(description) = self
                .consumer
                .role_description_fresh(self.consumer.connection_epoch())
                .await
            {
                if !worker_cache::declares_tool_waits(&description) {
                    worker_cache::fit_reused_plan(&root, &mut plan, &description).await?;
                    result = send_worker_tool_refetch(&port, provider, generation, plan).await;
                }
            }
        }
        result?;
        if let Some((catalogs, digest)) = fleet_digest {
            catalogs.record(&claim, digest);
            if let Some(pins) = state.worker_refetched_pins.as_mut() {
                pins.providers.remove(provider);
            }
        } else if let RefetchTrigger::Event(change) = trigger {
            if state
                .worker_refetched_pins
                .as_ref()
                .is_none_or(|pins| pins.session != session)
            {
                state.worker_refetched_pins = Some(RefetchedPins {
                    session: session.into(),
                    providers: BTreeMap::new(),
                });
            }
            state
                .worker_refetched_pins
                .as_mut()
                .unwrap()
                .providers
                .entry(provider.into())
                .or_default()
                .insert(change.tool.clone(), change.current.clone());
        }
        if self
            .current_worker_refetch_task(task_id, session, placement)?
            .is_some()
        {
            self.update_run_state(task_id, state)
                .map_err(|error| ErrorBody::new("store_error", error.to_string()))?;
        }
        Ok(Pass::Refreshed)
    }

    fn current_worker_refetch_task(
        &self,
        task_id: &str,
        session: &str,
        placement: &prefrontal_core::manager::substrate::WorkerPlacement,
    ) -> Result<Option<ManagerTaskRecord>, subc_protocol::ErrorBody> {
        self.store
            .get_task(task_id)
            .map_err(|error| subc_protocol::ErrorBody::new("store_error", error.to_string()))
            .map(|task| {
                task.filter(|task| {
                    task.session_id.as_deref() == Some(session)
                        && task.task_state.as_deref() == Some("running")
                        && task.recovery_state != "terminal"
                        && crate::work_run_state::runs_on_llm_runner(task)
                        && &task.worker_placement() == placement
                        && &self.placement() == placement
                })
            })
    }

    /// Called under the task's run-state lock, only at a new-turn send boundary.
    pub(super) async fn refresh_worker_plan_before_run(
        &self,
        task: &ManagerTaskRecord,
        root: &Path,
        session: &str,
        scope: Option<&subc_client_rs::ScopeSelector>,
        state: &mut LlmRunnerRunState,
    ) {
        use crate::runner_head::RunnerHeadPort;

        // Thalamus workers do not refresh plans between runs; their cache
        // settings, like the rest of the plan, take effect in a new session.
        if !(WORKER_PLAN_REFRESH || cfg!(test))
            || self.placement().module == super::THALAMUS_MODULE_ID
            || state.plan.is_none()
        {
            return;
        }
        let Some(composer) = self.worker_plan_composer.as_ref() else {
            return;
        };
        let status = crate::bus::broca_run_events::read_as(
            "worker_plan_refresh",
            self.consumer.status_snapshot(root, session, None),
        )
        .await;
        let idle = match status.map(|status| status.state) {
            Ok(Some(LlmRunnerLineageRunState::Idle)) => {
                if let Some(run) = state.current_run_id() {
                    matches!(
                        classify_idle_session_run(
                            crate::bus::broca_run_events::read_as(
                                "worker_plan_refresh",
                                self.consumer.status_snapshot(root, session, Some(run))
                            )
                            .await
                            .map(|status| status.state)
                        ),
                        IdleSessionRunCheck::Idle
                    )
                } else {
                    true
                }
            }
            Ok(status) => run_state_has_ended(status),
            Err(_) => false,
        };
        if !idle {
            return;
        }
        let result = async {
            let mut plan = composer
                .compose(task, root, scope)
                .await
                .map_err(|reason| {
                    subc_protocol::ErrorBody::new("worker_plan_composition_failed", reason)
                })?;
            let mut fallback_policy = None;
            if let Some(description) = self
                .consumer
                .role_description(self.consumer.connection_epoch())
                .await
                .filter(|reply| worker_cache::declares_cache_policy(reply))
            {
                let previous_cache = state
                    .refreshed_plan
                    .as_ref()
                    .and_then(|plan| plan.get("cache"))
                    .or_else(|| {
                        state
                            .last_send
                            .as_ref()
                            .and_then(|send| send.request.pointer("/plan/cache"))
                    })
                    .or_else(|| {
                        state
                            .session_send_frame
                            .as_ref()
                            .and_then(|frame| frame.repeated.get("cache"))
                    });
                let mut policy = crate::cache_policy::with_legacy_ttl(
                    crate::cache_policy::for_root(root).await.map_err(|error| {
                        subc_protocol::ErrorBody::new(error.token(), error.message())
                    })?,
                    previous_cache,
                );
                // Keep the warming decision the session was created with.
                if previous_cache
                    .and_then(|cache| cache.get("keep_warm"))
                    .and_then(serde_json::Value::as_str)
                    == Some("off")
                {
                    crate::cache_policy::never_warm(&mut policy);
                }
                if worker_send_is_mason(task, &Value::Null, state) {
                    worker_cache::normalize_worker_policy(&mut policy);
                    let old_policy = policy.clone();
                    worker_cache::prefer_tool_waits(&mut policy, &description);
                    if policy.keep_warm != old_policy.keep_warm {
                        fallback_policy = Some(old_policy);
                    }
                }
                crate::cache_policy::decorate_plan(&mut plan, policy).map_err(cache_plan_error)?;
            }
            state.plan_app_server_state = Some(plan.app_server_state.clone());
            // Absence evidence must survive even an unchanged or refused refresh,
            // otherwise repeated recompositions would restart the grace window.
            self.update_run_state(&task.background_task_id, state.clone())
                .map_err(|error| subc_protocol::ErrorBody::new("store_error", error.to_string()))?;
            if worker_send_is_mason(task, &Value::Null, state)
                && !recorded_worker_plan(state).is_some_and(|previous| {
                    compaction_provider(previous) == compaction_provider(&plan.value)
                })
            {
                return Ok(());
            }
            if state
                .plan
                .as_ref()
                .is_some_and(|old| old.identity == plan.identity)
                && !fingerprints_changed(
                    &state.plan_provider_fingerprints,
                    &plan.provider_fingerprints,
                )
            {
                // Legacy sessions and providers without a digest have no comparison
                // evidence. Record newly available fingerprints and keep the existing plan.
                let before = state.plan_provider_fingerprints.clone();
                state
                    .plan_provider_fingerprints
                    .extend(plan.provider_fingerprints);
                if state.plan_provider_fingerprints != before {
                    self.update_run_state(&task.background_task_id, state.clone())
                        .map_err(|error| {
                            subc_protocol::ErrorBody::new("store_error", error.to_string())
                        })?;
                }
                return Ok(());
            }
            if !self
                .consumer
                .mode3_feature_advertised("session_change")
                .await
            {
                return Err(subc_protocol::ErrorBody::new(
                    "session_change_unadvertised",
                    "session_change is not declared",
                ));
            }
            state.plan_refresh_generation += 1;
            self.update_run_state(&task.background_task_id, state.clone())
                .map_err(|error| subc_protocol::ErrorBody::new("store_error", error.to_string()))?;
            let request_for = |plan: &FetchPlan| {
                crate::runner_head_refresh::refresh_request(
                    plan.value
                        .as_object()
                        .cloned()
                        .expect("composed plan object"),
                    "immediately",
                    state.plan_refresh_generation,
                )
            };
            let port = WorkerRefreshPort {
                consumer: &self.consumer,
                root,
                session,
                scope,
            };
            let mut request = request_for(&plan);
            let mut reply = port.call("session.refresh", json!(request)).await;
            if let Some(policy) = fallback_policy.filter(|_| {
                reply
                    .as_ref()
                    .is_err_and(|error| worker_cache::cache_refused(error, "plan.cache"))
            }) {
                if let Ok(description) = self
                    .consumer
                    .role_description_fresh(self.consumer.connection_epoch())
                    .await
                {
                    if !worker_cache::declares_tool_waits(&description) {
                        if worker_cache::declares_cache_policy(&description) {
                            crate::cache_policy::decorate_plan(&mut plan, policy)
                                .map_err(cache_plan_error)?;
                        } else {
                            plan.value
                                .as_object_mut()
                                .expect("composed plan object")
                                .remove("cache");
                            plan.identity = crate::fetch_plan::plan::plan_identity(&plan.value)
                                .map_err(cache_plan_error)?;
                        }
                        request = request_for(&plan);
                        reply = port.call("session.refresh", json!(request)).await;
                    }
                }
            }
            crate::runner_head_refresh::validate_refresh_reply(&request, reply)?;
            let record = state.plan.as_mut().expect("existing planned session");
            record.identity = plan.identity;
            record.composition_digest = plan.composition_digest;
            record.granted_capabilities.clear();
            state.worker_refetched_pins = None;
            state.refreshed_plan = Some(plan.value);
            state
                .plan_provider_fingerprints
                .extend(plan.provider_fingerprints);
            self.update_run_state(&task.background_task_id, state.clone())
                .map_err(|error| subc_protocol::ErrorBody::new("store_error", error.to_string()))?;
            Ok(())
        }
        .await;
        if let Err(error) = result {
            composer.log(&failure_line(&task.background_task_id, &error));
        }
    }
}

async fn send_worker_tool_refetch(
    port: &WorkerRefreshPort<'_>,
    provider: &str,
    generation: u64,
    plan: serde_json::Map<String, Value>,
) -> Result<(), subc_protocol::ErrorBody> {
    use crate::runner_head_refresh::{refresh_request, send_tool_refetch, validate_refresh_reply};

    let request =
        refresh_request(plan, "immediately", generation).with_refetch(vec![provider.to_owned()]);
    validate_refresh_reply(
        &request,
        send_tool_refetch(port, port.session, &request, json!(request)).await,
    )?;
    Ok(())
}

fn cache_plan_error(error: crate::fetch_plan::plan::PlanError) -> subc_protocol::ErrorBody {
    subc_protocol::ErrorBody::new("worker_plan_composition_failed", error.to_string())
}

#[cfg(test)]
mod tests;
