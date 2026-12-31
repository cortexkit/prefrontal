use super::{model::ChangeError, *};
use std::{future::Future, path::Path, pin::Pin};

use cortexkit_role_llm_runner::session_retention::ReleaseState;
use prefrontal_base::{
    agent_hire::head_choices,
    catalog_follower::{contains_management_operation, shared_daemon_catalog_consumer},
    fetch_plan::{
        admission,
        preflight::{
            refusal_retry_class, ManifestCache, PreflightError, PreflightPort, Preflighter,
            StepDeclaration,
        },
        step_transform,
    },
    inbox::runner_head::{verdict, Verdict},
    llm_runner_consumer::session_retention,
    outbound_scope::{core_scope_selector, open_core_route_scoped_raw},
    runner_head::{declared_groups, declares_group, refuses_the_model},
    scope_owner::{
        quick_sessions::quick_session_scope, scope_set_changed, wait_next_sync_pass,
        wait_scope_held, SCOPE_SYNC_WAIT,
    },
    task_lifecycle::launch_admission::require_folder_approval,
};
use prefrontal_core_module::manager_runtime::ManagerRuntime;
use rand_core::{OsRng, RngCore};
use subc_client_rs::{CallError, CallOptions, CatalogList};
use subc_protocol::{BindIdentity, RouteTarget};

pub(in crate::app_operation) struct QuickRuntime<'a>(
    pub(in crate::app_operation) &'a ManagerRuntime,
);

struct CatalogPort<'a> {
    runtime: &'a QuickRuntime<'a>,
    row: &'a StoredSession,
}

type CatalogReply<'a> = Pin<Box<dyn Future<Output = Result<Value, PreflightError>> + Send + 'a>>;

impl CatalogPort<'_> {
    async fn request(
        &self,
        module: &str,
        stage: &'static str,
        request: Value,
    ) -> Result<Value, PreflightError> {
        self.runtime
            .call(
                self.row,
                module,
                json!({"name":stage,"arguments":request}),
                true,
                true,
            )
            .await
            .map(|body| body.get("result").cloned().unwrap_or(body))
            .map_err(|error| PreflightError::Transport {
                module: module.to_owned(),
                stage,
                code: "session_catalog_unavailable".into(),
                message: error.to_string(),
            })
    }

    /// One request about hooks, on the module's own route under the chat's scope.
    async fn module_request(
        &self,
        module: &str,
        method: &'static str,
        params: Value,
    ) -> Result<Value, PreflightError> {
        let request = json!({"method":method,"params":params});
        self.runtime
            .request(
                self.row,
                RouteTarget::ManagementSurface {
                    module_id: module.into(),
                },
                module,
                request,
                true,
                hook_options(),
            )
            .await
            .map(|body| body.get("result").cloned().unwrap_or(body))
            .map_err(|error| hook_request_error(module, method, error))
    }
}

/// The step-transform contract has a caller name the version it speaks on the
/// route itself.
pub(super) fn hook_options() -> CallOptions {
    use cortexkit_role_step_transform_provider::{ROLE, VERSION};
    CallOptions {
        timeout: Duration::from_secs(8),
        role_versions: Some([(ROLE.to_owned(), VERSION.to_owned())].into()),
        ..Default::default()
    }
}

/// A module that can't be reached gave no answer yet, so the chat waits for it.
/// Only a refusal by the module itself is an answer.
pub(super) fn hook_request_error(
    module: &str,
    method: &'static str,
    error: CallError,
) -> PreflightError {
    match error {
        CallError::Module(error) => PreflightError::Refused {
            module: module.to_owned(),
            temporary: refusal_retry_class(error.detail.as_ref()),
            code: error.code,
            message: error.message,
        },
        error => PreflightError::Transport {
            module: module.to_owned(),
            stage: method,
            code: "preflight_unavailable".into(),
            message: error.to_string(),
        },
    }
}

impl PreflightPort for CatalogPort<'_> {
    fn catalog<'a>(&'a self, module: &'a str, _: &'a Path, request: Value) -> CatalogReply<'a> {
        Box::pin(self.request(module, "tool.catalog", request))
    }

    fn describe<'a>(&'a self, module: &'a str, _: &'a Path) -> CatalogReply<'a> {
        Box::pin(self.request(module, "role.describe", json!({})))
    }

    fn step_declaration<'a>(
        &'a self,
        module: &'a str,
        _: &'a Path,
        preset: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<StepDeclaration, PreflightError>> + Send + 'a>> {
        Box::pin(step_transform::ask(
            module,
            preset,
            move |method, params| self.module_request(module, method, params),
        ))
    }
}

pub(in super::super) fn host<'a>(
    runner: &'a str,
    harness: &'a str,
) -> Result<(&'a str, &'a str), ErrorBody> {
    match (runner, harness) {
        value @ (("broca", "broca") | ("thalamus-harness", "opencode2" | "claude-code" | "pi")) => {
            Ok(value)
        }
        _ => Err(refusal("host_unavailable")),
    }
}

fn fresh_id() -> Result<String, ErrorBody> {
    let mut bytes = [0; 16];
    OsRng
        .try_fill_bytes(&mut bytes)
        .map_err(|_| refusal("session_store_unavailable"))?;
    Ok(bytes.iter().map(|b| format!("{b:02x}")).collect())
}

/// Chat Views tells quick sessions from other chats by this form, also while
/// prefrontal doesn't answer. No other chat gets it (test-vectors/quick-sessions-v1).
fn fresh_address() -> Result<String, ErrorBody> {
    Ok(format!("quick-session-{}", fresh_id()?))
}

#[test]
fn a_quick_sessions_address_has_the_form_that_other_modules_rely_on() {
    let address = fresh_address().unwrap();
    let digits = address.strip_prefix("quick-session-").unwrap();
    assert_eq!(digits.len(), 32);
    assert!(digits.chars().all(|c| matches!(c, '0'..='9' | 'a'..='f')));
}

fn wire_error(error: impl std::fmt::Display) -> CallError {
    CallError::NotSent(error.to_string().into())
}

impl QuickRuntime<'_> {
    pub(in crate::app_operation) async fn call(
        &self,
        row: &StoredSession,
        module: &str,
        body: Value,
        scope: bool,
        tools: bool,
    ) -> Result<Value, CallError> {
        let options = CallOptions {
            timeout: Duration::from_secs(if tools { 8 } else { 20 }),
            role_versions: tools.then(|| {
                [(
                    cortexkit_role_tool_provider::ROLE.to_owned(),
                    cortexkit_role_tool_provider::VERSION.to_owned(),
                )]
                .into()
            }),
            ..Default::default()
        };
        let target = if tools {
            RouteTarget::ToolProvider {
                module_id: module.into(),
            }
        } else {
            RouteTarget::ManagementSurface {
                module_id: module.into(),
            }
        };
        self.request(row, target, module, body, scope, options)
            .await
    }

    async fn request(
        &self,
        row: &StoredSession,
        target: RouteTarget,
        module: &str,
        body: Value,
        scope: bool,
        options: CallOptions,
    ) -> Result<Value, CallError> {
        let consumer =
            shared_daemon_catalog_consumer(self.0.connection_file(), &self.0.catalog_consumer())
                .await
                .map_err(|error| wire_error(error.message))?;
        let identity = BindIdentity::new(&row.harness, &row.session);
        let handle = if scope {
            let record = quick_session_scope(row);
            wait_scope_held(&record.scope_ref, record.scope_epoch, SCOPE_SYNC_WAIT)
                .await
                .map_err(wire_error)?;
            let selector = core_scope_selector(
                &record.scope_ref,
                record.scope_epoch,
                &record.attributes,
                module,
            )
            .map_err(|error| wire_error(error.error_body().message))?;
            open_core_route_scoped_raw(
                &consumer,
                target,
                module,
                identity,
                selector,
                &record.attributes,
                options.clone(),
            )
            .await?
        } else {
            prefrontal_base::route_open::open_route(&consumer, target, identity, options.clone())
                .await?
        };
        let result = consumer
            .request(&handle, body.to_string().into_bytes(), options)
            .await;
        let _ = consumer
            .close_handle(&handle, subc_client_rs::CloseRouteOptions::default())
            .await;
        serde_json::from_slice(&result?)
            .map_err(|error| CallError::OutcomeUnknown(error.to_string().into()))
    }
}

impl QuickRuntime<'_> {
    async fn offers(&self, runner: &str, harness: &str, model: &ModelRef) -> Result<(), ErrorBody> {
        match head_choices::offered_for_host(
            self.0.connection_file(),
            &self.0.catalog_consumer(),
            runner,
            harness,
            model,
            Duration::from_secs(3),
        )
        .await
        {
            Ok(Some(true)) => Ok(()),
            Ok(Some(false)) => Err(refusal("model_unavailable")),
            _ => Err(refusal("host_unavailable")),
        }
    }

    async fn describe_runner(&self, row: &StoredSession) -> Result<Value, ErrorBody> {
        self.call(
            row,
            &row.runner,
            json!({"method":"role.describe","params":{}}),
            false,
            false,
        )
        .await
        .map(|answer| answer.get("result").cloned().unwrap_or(answer))
        .map_err(|_| refusal("host_unavailable"))
    }

    async fn project_folder(
        &self,
        project_id: &str,
        folder: Option<&str>,
    ) -> Result<String, ErrorBody> {
        let projects = self.0.shared_projects_consumer();
        let project = projects
            .enumerate()
            .await
            .map_err(|_| refusal("session_store_unavailable"))?
            .projects
            .into_iter()
            .find(|project| !project.implicit && project.project_id == project_id)
            .ok_or_else(|| refusal("project_not_found"))?;
        if project.roots.is_empty() {
            return Err(refusal("session_needs_folder"));
        }
        let folder = folder.unwrap_or(&project.roots[0]);
        if self
            .0
            .store
            .project_folder_is_held(project_id, folder)
            .map_err(store_error)?
        {
            return Err(refusal("project_folder_changing"));
        }
        if !std::path::Path::new(folder).is_absolute()
            || subc_protocol::scope::validate_project_id(&project.project_id).is_err()
        {
            return Err(refusal("folder_not_approved"));
        }
        let folder = std::fs::canonicalize(folder).map_err(|_| refusal("folder_not_approved"))?;
        // The daemon's own spelling: the scope's stamp comes back with it.
        let folder =
            picked_folder::daemon_path(folder).ok_or_else(|| refusal("folder_not_approved"))?;
        require_folder_approval(&projects, &folder, Some(&project.project_id), true)
            .await
            .map_err(|error| {
                refusal(if error.starts_with("project_folder_changing:") {
                    "project_folder_changing"
                } else {
                    "folder_not_approved"
                })
            })?;
        Ok(folder)
    }
}

#[subc_client_rs::async_trait]
impl SessionPort for QuickRuntime<'_> {
    fn computer(&self, store: &AlfonsoCoreStore) -> Result<Value, ErrorBody> {
        let id = self.0.ensure_local_machine_binding().map_err(|error| {
            tracing::warn!(code = %error.code, "could not read quick session owning computer");
            refusal("session_store_unavailable")
        })?;
        // Use the same computer name the Agents and Projects list shows.
        let name = store
            .local_computer_name()
            .map_err(|_| refusal("session_store_unavailable"))?
            .or_else(prefrontal_base::host_name::host_name)
            .unwrap_or_else(|| "This computer".into());
        Ok(json!({"id":id,"name":name}))
    }

    async fn resolve_open(
        &self,
        store: &AlfonsoCoreStore,
        key: &str,
        request: &Open,
    ) -> Result<StoredSession, ErrorBody> {
        let folder = match (request.project_id.as_deref(), request.folder.as_deref()) {
            (Some(project), folder) => Some(self.project_folder(project, folder).await?),
            (None, Some(folder)) => Some(picked_folder::resolve(folder).await?),
            (None, None) => None,
        };
        let (runner, harness) = host(&request.host.runner, &request.host.harness)?;
        if !request.model.is_valid() {
            return Err(refusal("model_unavailable"));
        }
        self.offers(runner, harness, &request.model).await?;
        let now = prefrontal_base::clock::now_ms();
        let id = format!("qs_{}", fresh_id()?);
        let own_folder = folder.is_none();
        let folder = match folder {
            Some(folder) => folder,
            None => own_folder::spelling(store, &id)?,
        };
        Ok(StoredSession {
            id,
            project_id: request.project_id.clone(),
            folder,
            own_folder,
            persona: request.persona.clone(),
            persona_version: String::new(),
            persona_incarnation: String::new(),
            persona_revision_json: String::new(),
            persona_templates_json: String::new(),
            title: request.title.clone(),
            person_title: None,
            model_provider: request.model.provider.clone(),
            model_id: request.model.model.clone(),
            model_variant: request.model.variant.clone(),
            model_service_tier: stored_tier(&request.model),
            runner: runner.into(),
            harness: harness.into(),
            session: fresh_address()?,
            scope: fresh_id()?,
            scope_epoch: 1,
            restore_folder: None,
            created_at_ms: now,
            open_request_key: key.into(),
            context_provider: None,
            last_activity_at_ms: None,
            last_turn_failed: None,
        })
    }

    async fn offered(&self, row: &StoredSession) -> Result<(), ErrorBody> {
        self.offers(&row.runner, &row.harness, &row_model(row))
            .await
    }

    async fn prepare(&self, row: &StoredSession, needs: &[&str]) -> Result<Value, ErrorBody> {
        let modules = self
            .0
            .daemon_catalog_modules()
            .await
            .map_err(|_| refusal("host_unavailable"))?;
        let describe = &self.describe_runner(row).await?;
        if !admission::describe_advertises_plans(describe) || !session_retention::declared(describe)
        {
            tracing::warn!(
                runner = %row.runner,
                "the runner doesn't declare what a quick session needs"
            );
            return Err(refusal("host_unavailable"));
        }
        let declared = declared_groups(describe).unwrap_or_default();
        let missing = needs
            .iter()
            .find(|need| !declared.iter().any(|group| group == *need));
        if let Some(group) = missing {
            tracing::warn!(runner = %row.runner, group, "the runner can't change an open session");
            return Err(refusal("host_unavailable"));
        }
        let computer = self
            .0
            .ensure_local_machine_binding()
            .map_err(|_| refusal("session_store_unavailable"))?;
        let hook_policy = self
            .0
            .module_hook_policy(&modules)
            .await
            .map_err(|_| refusal("host_unavailable"))?;
        // Catalogs may depend on the chat's scope, so never reuse another
        // session's preflight results for these scoped requests.
        let preflighter = Preflighter::new(
            Arc::new(ManifestCache::new()),
            CatalogPort { runtime: self, row },
            &computer,
        )
        .with_hook_policy(hook_policy);
        plan::compose(preflighter, row, &modules, describe).await
    }

    async fn send(&self, row: &StoredSession, params: Value) -> Result<Value, FirstSendError> {
        personas::check_archive(row, self.0.persona.catalog_consumer())
            .map_err(FirstSendError::Refused)?;
        let result = self
            .call(
                row,
                &row.runner,
                json!({"method":"session.send","params":params}),
                true,
                false,
            )
            .await;
        match result {
            Ok(answer)
                if matches!(
                    answer["result"]["delivered"]["as"].as_str(),
                    Some("step" | "turn")
                ) =>
            {
                Ok(answer)
            }
            Ok(answer) if answer.get("result").is_some() => {
                if let Some(kind) = SpendingWait::from_undelivered_send(&answer["result"]) {
                    return Err(FirstSendError::SpendingWaitRefused(kind));
                }
                if let Some((kind, wait)) = lost_opens::spending_wait_pending(&answer["result"]) {
                    return Err(FirstSendError::SpendingWaitPending(kind, wait));
                }
                match verdict(&Ok(answer["result"].clone())) {
                    Verdict::Landed => Ok(answer),
                    Verdict::Refused(_) => {
                        tracing::warn!(
                            runner = %row.runner,
                            harness = %row.harness,
                            answer = %answer["result"],
                            "the runner refused a quick session's first message"
                        );
                        Err(FirstSendError::Refused(runner_refused(
                            row,
                            "host_unavailable",
                            answer["result"].get("detail"),
                        )))
                    }
                    Verdict::Unknown(_) => Err(FirstSendError::Uncertain),
                }
            }
            Err(CallError::Module(error)) => {
                if error.code == prefrontal_base::llm_runner_consumer::SEND_OUTCOME_UNKNOWN {
                    return Err(FirstSendError::FinalUnknown);
                }
                if let Some(kind) = SpendingWait::from_code(&error.code) {
                    return Err(FirstSendError::SpendingWaitRefused(kind));
                }
                if error.code == session_retention::BACKUP_UNSUPPORTED {
                    return Err(FirstSendError::BackupUnsupported);
                }
                let code = start_refusal_code(&error);
                tracing::warn!(
                    runner = %row.runner,
                    harness = %row.harness,
                    code = %error.code,
                    message = %error.message,
                    "the runner refused to start a quick session"
                );
                Err(FirstSendError::Refused(runner_refused(
                    row,
                    code,
                    error.detail.as_ref(),
                )))
            }
            _ => Err(FirstSendError::Uncertain),
        }
    }

    async fn first_send_fate(&self, row: &StoredSession, send_id: &str) -> SendFate {
        use cortexkit_role_llm_runner::{capabilities::SEND_STATUS, ops::SESSION_SEND_STATUS};
        // Any other runner tells it only in answer to the same send again, which
        // would start a chat that nobody waits for any more.
        let answers = self
            .describe_runner(row)
            .await
            .is_ok_and(|describe| declares_group(&describe, SEND_STATUS));
        if !answers {
            return SendFate::Unknown;
        }
        lost_opens::read_fate(
            self.call(
                row,
                &row.runner,
                json!({"method":SESSION_SEND_STATUS,"params":{"send_id":send_id}}),
                true,
                false,
            )
            .await,
        )
    }

    async fn model_change_read(&self, row: &StoredSession, method: &str, params: Value) -> Reply {
        self.call(
            row,
            &row.runner,
            json!({"method":method,"params":params}),
            method != "role.describe",
            false,
        )
        .await
        .map(|answer| answer.get("result").cloned().unwrap_or(answer))
        .map_err(|error| match error {
            CallError::Module(error) => error,
            _ => refusal("host_unavailable"),
        })
    }

    async fn change(
        &self,
        row: &StoredSession,
        params: Value,
    ) -> Result<Option<String>, ChangeError> {
        personas::check_archive(row, self.0.persona.catalog_consumer())
            .map_err(ChangeError::Refused)?;
        let generation = params["generation"].clone();
        let result = self
            .call(
                row,
                &row.runner,
                json!({"method":"session.refresh","params":params}),
                true,
                false,
            )
            .await;
        read_change(row, &generation, result)
    }

    async fn change_fate(&self, row: &StoredSession, generation: u64) -> ChangeFate {
        use cortexkit_role_llm_runner::ops::SESSION_BASELINE;
        let ask = json!({"method":SESSION_BASELINE,"params":{}});
        let baseline = self.call(row, &row.runner, ask, true, false).await;
        match lost_changes::read_accepted(baseline, generation) {
            Some(true) => {}
            Some(false) => return ChangeFate::NotTaken,
            None => return ChangeFate::Unknown,
        }
        self.session_model(row)
            .await
            .map_or(ChangeFate::Unknown, ChangeFate::Taken)
    }

    async fn session_model(&self, row: &StoredSession) -> Option<ModelRef> {
        use cortexkit_role_llm_runner::ops::SESSION_HEAD;
        let ask = json!({"method":SESSION_HEAD,"params":{}});
        lost_changes::read_model(self.call(row, &row.runner, ask, true, false).await)
    }

    async fn forget_views(&self, row: &StoredSession) -> Result<(), ErrorBody> {
        let catalog =
            shared_daemon_catalog_consumer(self.0.connection_file(), &self.0.catalog_consumer())
                .await
                .map_err(|_| refusal("host_unavailable"))?
                .catalog_list()
                .await
                .map_err(|_| refusal("host_unavailable"))?;
        if !can_forget(&catalog) {
            return Ok(());
        }
        read_forgotten(
            self.call(row, CHAT_VIEWS, forget_request(row), false, false)
                .await,
        )
    }

    async fn release_runner(&self, row: &StoredSession) -> Result<(), ErrorBody> {
        read_release(
            self.call(
                row,
                &row.runner,
                json!({"method":"session.release","params":{}}),
                true,
                false,
            )
            .await,
        )
    }

    async fn erase_context(&self, row: &StoredSession) -> Result<(), ErrorBody> {
        let provider = row
            .context_provider
            .as_deref()
            .ok_or_else(|| refusal("session_store_unavailable"))?;
        read_erase(
            self.call(row, provider, erase_request(row), false, false)
                .await,
        )
    }

    async fn release_scope(&self) -> Result<(), ErrorBody> {
        scope_set_changed();
        wait_next_sync_pass(SCOPE_SYNC_WAIT)
            .await
            .map_err(|_| refusal("session_store_unavailable"))
    }
}

/// Whether the runner took the release. After `pending` it deletes the chat by
/// itself, as soon as nothing needs the files any more, and refuses every
/// message until then. No further call is needed.
pub(super) fn read_release(answer: Result<Value, CallError>) -> Result<(), ErrorBody> {
    let state = match answer {
        Ok(answer) => serde_json::from_value(answer["result"]["state"].clone()),
        Err(CallError::Module(error)) => return Err(error),
        Err(_) => return Err(refusal("host_unavailable")),
    };
    match state {
        Ok(ReleaseState::Pending | ReleaseState::Deleted | ReleaseState::Absent) => Ok(()),
        _ => Err(refusal("host_unavailable")),
    }
}

/// What a refused first message says to the person.
pub(super) fn start_refusal_code(error: &ErrorBody) -> &'static str {
    match error.code.as_str() {
        "model_unavailable" | "model_not_supported" | "model_not_offered" => "model_unavailable",
        "session_persona_archive_missing" => "session_persona_archive_missing",
        _ if refuses_the_model(error.detail.as_ref()) => "model_unavailable",
        _ => "host_unavailable",
    }
}

/// What the runner's answer to a changed plan says about the session.
pub(super) fn read_change(
    row: &StoredSession,
    generation: &Value,
    answer: Result<Value, CallError>,
) -> Result<Option<String>, ChangeError> {
    use cortexkit_role_llm_runner::{
        errors::GENERATION_STALE, session_change::GenerationStaleDetail,
    };
    let error = match answer {
        Ok(answer) if answer["result"]["accepted_generation"] == *generation => {
            return Ok(model_moment::actual(&answer["result"]).map(str::to_owned));
        }
        Err(CallError::Module(error)) => error,
        Err(CallError::NotSent(_)) => {
            return Err(ChangeError::Refused(refusal("host_unavailable")))
        }
        _ => return Err(ChangeError::Uncertain),
    };
    if error.code == GENERATION_STALE {
        let detail = error.detail.clone().unwrap_or_default();
        if let Ok(stale) = serde_json::from_value::<GenerationStaleDetail>(detail) {
            return Err(ChangeError::Stale(stale.accepted));
        }
    }
    tracing::warn!(
        runner = %row.runner,
        harness = %row.harness,
        code = %error.code,
        message = %error.message,
        "the runner refused another model for a quick session"
    );
    let code = if refuses_the_model(error.detail.as_ref()) {
        "model_unavailable"
    } else {
        "host_unavailable"
    };
    Err(ChangeError::Refused(runner_refused(
        row,
        code,
        error.detail.as_ref(),
    )))
}

fn runner_refused(row: &StoredSession, code: &str, detail: Option<&Value>) -> ErrorBody {
    let mut error = refusal(code);
    if let Some(causes) = detail.and_then(prefrontal_core::causes::Causes::from_detail) {
        error.detail = Some(causes.add_to_detail(Some(json!({"refusing_module": row.runner}))));
    }
    // Which part of the choice was refused, so that an app can name the effort.
    if let Some(field) = detail
        .filter(|detail| refuses_the_model(Some(detail)))
        .and_then(|detail| detail["field"].as_str())
    {
        error.detail.get_or_insert_with(|| json!({}))["field"] = json!(field);
    }
    error
}

const CHAT_VIEWS: &str = "occipital";
const FORGET: &str = "chats.forget";

/// False for a version of Chat Views that can't delete what it keeps. One that isn't
/// registered right now can be starting, so it has to be asked.
pub(super) fn can_forget(catalog: &CatalogList) -> bool {
    let registered = catalog
        .modules
        .iter()
        .any(|entry| entry.module_id == CHAT_VIEWS && !entry.roles.is_empty());
    !registered || contains_management_operation(catalog, CHAT_VIEWS, FORGET)
}

pub(super) fn forget_request(row: &StoredSession) -> Value {
    json!({"method":FORGET,"params":{"chats":[
        {"runner":row.runner,"harness":row.harness,"session":row.session}
    ]}})
}

/// Whether Chat Views keeps nothing of the chat any more.
pub(super) fn read_forgotten(answer: Result<Value, CallError>) -> Result<(), ErrorBody> {
    let answer = match answer {
        Ok(answer) => answer,
        Err(CallError::Module(error)) => return Err(error),
        Err(_) => return Err(refusal("host_unavailable")),
    };
    let gone = |chat: &Value| matches!(chat["outcome"].as_str(), Some("deleted" | "already_gone"));
    match answer["result"]["forgotten"].as_array().map(Vec::as_slice) {
        Some([chat]) if gone(chat) => Ok(()),
        _ => Err(refusal("host_unavailable")),
    }
}

pub(super) fn erase_request(row: &StoredSession) -> Value {
    json!({"method":"chat.erase","params":{"harness":row.harness,"session":row.session}})
}

/// Ask Magic Context to erase its records of a worker chat, on a management
/// route bound to that chat as [`QuickRuntime::call`] binds a quick session.
pub(in crate::app_operation) async fn erase_worker_chat(
    manager: &ManagerRuntime,
    module: &str,
    harness: &str,
    session: &str,
) -> Result<(), ErrorBody> {
    let call = async {
        let consumer =
            shared_daemon_catalog_consumer(manager.connection_file(), &manager.catalog_consumer())
                .await
                .map_err(|error| wire_error(error.message))?;
        let options = CallOptions {
            timeout: Duration::from_secs(20),
            ..Default::default()
        };
        let handle = prefrontal_base::route_open::open_route(
            &consumer,
            RouteTarget::ManagementSurface {
                module_id: module.into(),
            },
            BindIdentity::new(harness, session),
            options.clone(),
        )
        .await?;
        let body = json!({"method":"chat.erase","params":{"harness":harness,"session":session}});
        let result = consumer
            .request(&handle, body.to_string().into_bytes(), options)
            .await;
        let _ = consumer
            .close_handle(&handle, subc_client_rs::CloseRouteOptions::default())
            .await;
        serde_json::from_slice(&result?)
            .map_err(|error| CallError::OutcomeUnknown(error.to_string().into()))
    };
    read_erase(call.await)
}

pub(in crate::app_operation) fn read_erase(
    answer: Result<Value, CallError>,
) -> Result<(), ErrorBody> {
    let refusal_code = |code| match code {
        Some("not_a_session") => refusal("not_a_session"),
        Some("chat_live") => refusal("chat_live"),
        _ => refusal("session_store_unavailable"),
    };
    let answer = match answer {
        Err(CallError::Module(error)) => return Err(refusal_code(Some(&error.code))),
        Err(_) => return Err(refusal_code(None)),
        Ok(body) => body,
    };
    if let Some(error) = answer.get("error") {
        return Err(refusal_code(error["code"].as_str()));
    }
    let reply = &answer["result"];
    if reply["erased"] == true || (reply["erased"] == false && reply["reason"] == "absent") {
        Ok(())
    } else {
        Err(refusal("session_store_unavailable"))
    }
}
