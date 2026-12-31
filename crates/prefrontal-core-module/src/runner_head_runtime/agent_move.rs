use super::*;
use crate::agent_move::incoming::{self, MoveAdoption};
use crate::agent_move::MoveReceiver;
use cortexkit_role_agent_data::errors::{
    ErrorBody as MoveError, ParticipantFailedDetail, RefusalCode,
};
use prefrontal_core_store::agent_move::{
    MoveCheckoutPlan, MoveContent, MoveHeader, MoveHome, MovePlanItem,
};
use prefrontal_core_store::runner_head::RunnerHeadBinding;

fn head_is_moving() -> ErrorBody {
    let mut error = refuse(
        "agent_move_frozen",
        prefrontal_core_store::agent_move::FROZEN_REFUSAL,
    );
    error.detail = Some(json!({"retryable":true}));
    error
}

impl ManagerRuntime {
    pub(super) fn refuse_reserved_runner_head(&self, agent: &str) -> Result<(), ErrorBody> {
        if self.store.runner_head_switch_open(agent).map_err(|_| {
            refuse(
                "runner_head_switch_store",
                "Couldn't read this agent's harness-switch state. Try again.",
            )
        })? {
            return Err(refuse("runner_head_switch_busy", "This agent has an open harness switch. Commit or abort it before moving the agent."));
        }
        self.refuse_moving_runner_head(agent)
    }

    /// Refuse a head that is arriving from another computer, or that has
    /// already left this one.
    fn refuse_moving_runner_head(&self, agent: &str) -> Result<(), ErrorBody> {
        if let Some(holder) = self
            .store
            .agent_move_destination(agent)
            .map_err(|err| refuse("runner_head_store", err.to_string()))?
        {
            return Err(refuse(
                "agent_move_released",
                prefrontal_core_store::agent_move::released_refusal(&holder),
            ));
        }
        if self
            .store
            .agent_move_reserved(agent)
            .map_err(|err| refuse("runner_head_store", err.to_string()))?
        {
            return Err(head_is_moving());
        }
        Ok(())
    }

    /// The same for a change that the person makes, which must also wait while
    /// the head's data is frozen here to leave.
    pub(super) fn refuse_change_of_moving_runner_head(&self, agent: &str) -> Result<(), ErrorBody> {
        if self
            .store
            .agent_move_leaving(agent)
            .map_err(|err| refuse("runner_head_store", err.to_string()))?
        {
            return Err(head_is_moving());
        }
        self.refuse_moving_runner_head(agent)
    }

    // Use the installed session scope without exposing the migrating residence
    // as live to callers before the runner confirms the pinned plan.
    pub(super) async fn move_runner_port(
        &self,
        binding: &RunnerHeadBinding,
        switching: bool,
    ) -> Result<(SubcRunnerHeadPort, HeadScope, Value), MoveError> {
        let (mut port, scope) = self.staged_runner_port(binding, switching).await?;
        let reply = port.describe().await;
        if let Err(error) = &reply {
            // The generic refusal below hides why the runner didn't answer;
            // keep the cause where an operator reading the log can find it.
            tracing::warn!(
                agent = %binding.agent_id,
                runner = %binding.runner_module,
                scope_ref = %scope.scope_ref,
                scope_epoch = scope.scope_epoch,
                code = %error.code,
                "move_runner_describe_failed: {}",
                error.message
            );
        }
        let describe =
            check_runner_head_describe(&binding.runner_module, reply.clone()).map_err(|err| {
                match &reply {
                    Err(cause) => unavailable(format!(
                        "{} The runner route answered {}: {}",
                        err.message, cause.code, cause.message
                    )),
                    Ok(_) => unavailable(err.message),
                }
            })?;
        if !declares_group(&describe, crate::runner_head::ADOPT_GROUP)
            || !crate::fetch_plan::admission::describe_advertises_plans(&describe)
        {
            return Err(unavailable(
                "the destination runner does not serve plan adoption yet",
            ));
        }
        Ok((port, scope, describe))
    }

    pub(crate) async fn staged_runner_port(
        &self,
        binding: &RunnerHeadBinding,
        switching: bool,
    ) -> Result<(SubcRunnerHeadPort, HeadScope), MoveError> {
        let expected = format!("{}:{}", binding.harness, binding.native_session);
        let row = self
            .store
            .session_scope_for_agent(&binding.agent_id)
            .map_err(unavailable)?
            .filter(|row| {
                row.removed_at.is_none() && row.bound_session.as_deref() == Some(&expected)
            })
            .ok_or_else(|| unavailable("the moved session scope has not been installed"))?;
        let scope = HeadScope {
            agent_id: binding.agent_id.clone(),
            session_id: binding.native_session.clone(),
            harness: binding.harness.clone(),
            attributes: crate::scope_owner::scope_record(&row, prefrontal_core::MODULE_ID)
                .attributes,
            scope_ref: row.scope_ref,
            scope_epoch: row.scope_epoch,
        };
        let mut port = self
            .runner_head_port_for_scope(
                scope.clone(),
                &binding.harness,
                Path::new(&binding.project_root),
                &binding.runner_module,
                true,
            )
            .await
            .map_err(|err| unavailable(err.message))?;
        port.switching = switching;
        Ok((port, scope))
    }

    /// The folder that a hire in a project without folders gets, for a Fonso
    /// that arrives in such a project.
    fn arriving_private_workspace(
        &self,
        header: &MoveHeader,
        project_id: &str,
    ) -> Result<String, MoveError> {
        let agent = self
            .store
            .get_agent_row(&header.agent_id)
            .map_err(unavailable)?
            .ok_or_else(|| unavailable("the arriving Fonso isn't in the agent list here yet"))?;
        prefrontal_base::head_workspace::for_rootless_fonso(&self.store, &agent)
            .map_err(|error| unavailable(format!("opening the private working folder: {error}")))?
            .filter(|workspace| workspace.project_id == project_id)
            .map(|workspace| workspace.path)
            // The stored copy of the projects follows Entorhinal a few seconds later.
            .ok_or_else(|| unavailable("the project list here isn't up to date yet"))
    }

    pub(super) async fn compose_moving_head(
        &self,
        binding: &RunnerHeadBinding,
        switching: bool,
    ) -> Result<MoveCheckoutPlan, MoveError> {
        let (_, scope, describe) = self.move_runner_port(binding, switching).await?;
        let model =
            crate::runner_head::binding_model(binding).map_err(|err| unavailable(err.message))?;
        let plan = self
            .compose_runner_head_plan(
                Path::new(&binding.project_root),
                &binding.runner_module,
                &model,
                runner_capabilities(&describe),
                scope,
                true,
                &describe,
            )
            .await
            .map_err(|err| unavailable(err.message))?;
        Ok(MoveCheckoutPlan {
            project_root: binding.project_root.clone(),
            plan: plan.value,
            identity: plan.identity,
            catalog_guard: plan.catalog_guard,
            missing_tool_providers: Default::default(),
            route_projection: plan.head_route_projection,
        })
    }
}

fn unavailable(reason: impl std::fmt::Display) -> MoveError {
    MoveError::new(RefusalCode::Unavailable, reason.to_string())
}

pub(crate) fn new_runner_session_id() -> Result<String, rand_core::Error> {
    use rand_core::RngCore;
    let mut uuid = [0u8; 16];
    rand_core::OsRng.try_fill_bytes(&mut uuid)?;
    uuid[6] = (uuid[6] & 0x0f) | 0x40;
    uuid[8] = (uuid[8] & 0x3f) | 0x80;
    Ok(format!("ses_{}", crate::digest_hex::lower_hex(&uuid)))
}

/// Hand a runner that already holds the moved head the pinned plan as the
/// session's pending change, through `session.refresh`. The generation is one
/// above the highest the runner accepted, as its baseline reports, and the
/// `immediately` rung applies the change from the session's next run, so
/// history the session already has is never rewritten. The answer carries that
/// generation so activation can raise the local refresh counter to it.
///
/// A `scope_owner_mismatch` naming a scope this module froze on the source
/// computer is answered as [`MoveAdoption::ScopeFrozenElsewhere`], whichever
/// of the two calls the runner refused; every other refusal fails.
pub async fn send_moved_plan(
    port: &dyn crate::runner_head::RunnerHeadPort,
    binding: &RunnerHeadBinding,
) -> Result<MoveAdoption, MoveError> {
    send_moved_plan_using(port, binding, None).await
}

pub(super) async fn send_moved_plan_using(
    port: &dyn crate::runner_head::RunnerHeadPort,
    binding: &RunnerHeadBinding,
    follow_refusal: Option<&mut Option<String>>,
) -> Result<MoveAdoption, MoveError> {
    let following = follow_refusal.is_some();
    let refused = |error: ErrorBody| match incoming::frozen_core_scope(&error) {
        Some(frozen) => Ok(MoveAdoption::ScopeFrozenElsewhere(frozen)),
        None if crate::runner_head::plan_stale(&error) => {
            Ok(MoveAdoption::PlanStale(error.message))
        }
        None if incoming::session_missing(&error)
            || following && matches!(error.code.as_str(), "unknown_session" | "session_left") =>
        {
            Ok(MoveAdoption::SessionMissing(error.message))
        }
        None => Err(unavailable(error.message)),
    };
    let baseline = match port.call("session.baseline", json!({})).await {
        Ok(reply) => reply,
        Err(error) => {
            if let Some(code) = follow_refusal {
                *code = Some(error.code.clone());
            }
            return refused(error);
        }
    };
    let accepted_generation = baseline["baseline"]["accepted_generation"].as_u64();
    if following && accepted_generation.is_none() {
        return Err(unavailable("the runner didn't say which plan its chat has"));
    }
    let generation = accepted_generation.unwrap_or(0)
        .checked_add(1)
        .ok_or_else(|| {
            unavailable("the runner's accepted plan generation is at its limit, so the moved Fonso's plan can't be resent")
        })?;
    let plan = binding.plan.as_object().cloned().ok_or_else(|| {
        unavailable("the moved Fonso's saved plan isn't a JSON object, so it can't be resent")
    })?;
    let request = crate::runner_head_refresh::refresh_request(
        plan,
        crate::runner_head_refresh::Policy::Immediately.as_str(),
        generation,
    );
    match port.call("session.refresh", json!(request)).await {
        Ok(reply) if reply["accepted_generation"].as_u64() == Some(generation) => {
            Ok(MoveAdoption::Pending { generation })
        }
        Ok(_) => Err(unavailable(
            "the runner accepted a different plan change than the one sent for the moved Fonso",
        )),
        Err(error) => {
            if let Some(code) = follow_refusal {
                *code = Some(error.code.clone());
            }
            refused(error)
        }
    }
}

/// Start the moved head's program with the pinned plan and adopt its chat under it.
/// A chat that comes back from its archive can hold another plan than this one, for
/// example when the kept plan had become stale. Repeating the adoption would then be
/// refused every time, so the plan goes to the chat as its pending change.
pub async fn start_moved_host(
    port: &dyn crate::runner_head::RunnerHeadPort,
    describe: &Value,
    binding: &RunnerHeadBinding,
    model: &crate::runner_head::ModelRef,
) -> Result<MoveAdoption, MoveError> {
    start_moved_host_using(port, describe, binding, model, None).await
}

pub(super) async fn start_moved_host_using(
    port: &dyn crate::runner_head::RunnerHeadPort,
    describe: &Value,
    binding: &RunnerHeadBinding,
    model: &crate::runner_head::ModelRef,
    follow_refusal: Option<&mut Option<String>>,
) -> Result<MoveAdoption, MoveError> {
    let started = crate::runner_head::start_and_adopt_classified(
        port,
        describe,
        &binding.plan,
        &binding.plan_identity,
        model,
        false,
    )
    .await;
    match started {
        Ok(outcome) if follow_refusal.is_some() && outcome.adopt.is_none() => Err(unavailable(
            "the runner started the chat without confirming its plan",
        )),
        Ok(_) => Ok(MoveAdoption::Taken),
        Err(failure)
            if failure.host_start_refused && crate::runner_head::plan_stale(&failure.error) =>
        {
            Ok(MoveAdoption::PlanStale(failure.error.message))
        }
        Err(failure)
            if incoming::session_missing(&failure.error)
                || follow_refusal.is_some()
                    && matches!(
                        failure.error.code.as_str(),
                        "unknown_session" | "session_left"
                    ) =>
        {
            Ok(MoveAdoption::SessionMissing(failure.error.message))
        }
        Err(failure)
            if !failure.host_start_refused
                && incoming::chat_has_another_plan(&failure.error, true) =>
        {
            send_moved_plan_using(port, binding, follow_refusal).await
        }
        Err(failure) => {
            if let Some(code) = follow_refusal {
                *code = Some(failure.error.code.clone());
            }
            Err(unavailable(failure.error.message))
        }
    }
}

/// Whether the runner starts a program for its chats. Model Runner doesn't.
pub(super) fn starts_host(describe: &Value) -> bool {
    serde_json::from_value::<cortexkit_role_llm_runner::describe::RoleDescribe>(describe.clone())
        .is_ok_and(|describe| {
            cortexkit_role_llm_runner::host_start::advertises_host_start(&describe)
        })
}

/// Whether the runner still has the chat of a Fonso that comes back from its archive here.
/// Starting it first would silently create an empty chat if it doesn't.
pub async fn find_archived_chat(
    port: &dyn crate::runner_head::RunnerHeadPort,
    binding: &RunnerHeadBinding,
    starts_host: bool,
) -> Result<bool, MoveError> {
    use crate::runner_head::{adopt_request, check_applied, OP_SESSION_ADOPT};
    let request = adopt_request(&binding.plan, &binding.plan_identity);
    let reply = match port.call(OP_SESSION_ADOPT, request).await {
        Ok(reply) => reply,
        Err(error) if incoming::archived_session_gone(&error) => return Ok(false),
        // The chat is there, and its plan is sent to it next.
        Err(error) if incoming::chat_has_another_plan(&error, starts_host) => return Ok(true),
        Err(error) => return Err(unavailable(error.message)),
    };
    check_applied(OP_SESSION_ADOPT, &reply, &binding.plan_identity)
        .map_err(|error| unavailable(error.message))?;
    Ok(true)
}

#[async_trait::async_trait]
impl MoveReceiver for ManagerRuntime {
    async fn registry_takes_sealed_parts(&self) -> bool {
        use crate::entorhinal_sessions::SessionService as _;
        self.session_service().data_refs_advertised().await
    }

    async fn lift_source_session_hold(&self, agent: &str) -> Result<(), MoveError> {
        self.lift_session_hold_for_move(agent)
            .await
            .map_err(unavailable)
    }

    fn prepared_plan(&self, agent: &str) -> Result<PathBuf, MoveError> {
        let dir = self
            .runner_head_data_dir()
            .map_err(|err| unavailable(err.message))?;
        prepared_plan_path(&dir, agent).map_err(|err| incoming::participant_failed(err.message))
    }

    async fn checkout(&self, header: &MoveHeader) -> Result<String, MoveError> {
        use crate::projects_consumer::{ProjectAdmission, ProjectResolveVia};
        let project_id = match header.home() {
            Some(MoveHome::Project(id)) => id,
            Some(MoveHome::Workspace(id)) => {
                return self
                    .approved_workspace_start_root(id, None)
                    .await
                    .map_err(|error| {
                        if error.code == "project_identity_unavailable" {
                            unavailable(error.message)
                        } else {
                            incoming::participant_failed(error.message)
                        }
                    });
            }
            None => {
                return Err(incoming::participant_failed(
                    "The move names no project or workspace for this Fonso.",
                ))
            }
        };
        let projects = self.projects_consumer();
        let catalog = projects
            .enumerate()
            .await
            .map_err(|err| unavailable(format!("project checkout lookup: {err:?}")))?;
        // Entorhinal marks a project that was registered without folders on any
        // computer. A project whose folders are only missing here isn't marked.
        if catalog.projects.iter().any(|project| {
            project.project_id == project_id && project.rootless && project.roots.is_empty()
        }) {
            return self.arriving_private_workspace(header, project_id);
        }
        let mut checkouts = std::collections::BTreeSet::new();
        for project in catalog
            .projects
            .into_iter()
            .filter(|project| project.project_id == project_id && !project.implicit)
        {
            for root in project.roots.into_iter().chain(
                project
                    .root_records
                    .into_iter()
                    .flatten()
                    .map(|record| record.root),
            ) {
                if checkouts.contains(&root) || !Path::new(&root).is_absolute() {
                    continue;
                }
                match std::fs::metadata(&root) {
                    Ok(meta) if meta.is_dir() => {}
                    Ok(_) => continue,
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(err) => {
                        return Err(unavailable(format!(
                            "checking registered checkout {root}: {err}"
                        )))
                    }
                }
                match projects.resolve_admission(&root, None).await {
                    ProjectAdmission::Resolved {
                        project_id: resolved,
                        via: ProjectResolveVia::Registered,
                        gone,
                        ..
                    } if resolved == project_id && gone != Some(true) => {
                        checkouts.insert(root);
                    }
                    ProjectAdmission::Unavailable { cause } => {
                        return Err(unavailable(format!(
                            "checking registered checkout {root}: {cause:?}"
                        )))
                    }
                    _ => {}
                }
            }
        }
        match checkouts.len() {
            1 => Ok(checkouts.into_iter().next().expect("one checkout")),
            0 => Err(incoming::participant_failed(format!(
                "No checkout of project {project_id} is registered on this computer."
            ))),
            _ => Err(incoming::participant_failed(format!(
                "More than one checkout of project {project_id} is registered on this computer."
            ))),
        }
    }

    async fn preflight(
        &self,
        header: &MoveHeader,
        content: &MoveContent,
        root: &str,
    ) -> Result<MoveCheckoutPlan, MoveError> {
        let model = content
            .runner_binding()
            .get("model_json")
            .and_then(Value::as_str)
            .and_then(|encoded| serde_json::from_str::<crate::runner_head::ModelRef>(encoded).ok())
            .filter(crate::runner_head::ModelRef::is_valid)
            .ok_or_else(|| {
                incoming::participant_failed("The carried runner-head model is invalid.")
            })?;
        let model_key = format!("{}/{}", model.provider, model.model);
        let names = self
            .routing_catalog_model_keys()
            .await
            .map_err(unavailable)?;
        if !names.contains(&model_key) {
            return Err(incoming::participant_failed(format!(
                "Unknown carried runner-head model {model_key}."
            )));
        }
        let modules = self
            .daemon_catalog_modules()
            .await
            .map_err(|err| unavailable(err.message))?;
        let missing_tool_providers = check_move_providers(header, &modules)?;
        // Defer scoped fetches until activation installs the destination scope.
        Ok(MoveCheckoutPlan {
            catalog_guard: None,
            missing_tool_providers,
            route_projection: None,
            project_root: root.into(),
            plan: Value::Null,
            identity: String::new(),
        })
    }

    async fn compose(&self, binding: &RunnerHeadBinding) -> Result<MoveCheckoutPlan, MoveError> {
        // Activation composes too, while the residence is still `migrating`
        // (see `adopt`).
        self.compose_moving_head(binding, true).await
    }

    async fn adopt(&self, binding: &RunnerHeadBinding) -> Result<MoveAdoption, MoveError> {
        // Activation runs while the moved head's residence is still `migrating`,
        // so no live residence names its session yet. Check the route against
        // the installed scope instead, as a harness switch's destination does.
        let (port, _, describe) = self.move_runner_port(binding, true).await?;
        let model =
            crate::runner_head::binding_model(binding).map_err(|err| unavailable(err.message))?;
        RunnerHeadStartBackend::sync_binding(self)
            .await
            .map_err(|err| unavailable(err.message))?;
        // A runner without `harness.host_start` (Model Runner) already holds the
        // moved head from its own half of the move, with its history and the
        // plan it froze on the source computer. Adopting refuses any other plan,
        // so hand it this computer's plan as the session's pending change.
        if !starts_host(&describe) {
            return send_moved_plan(&port, binding).await;
        }
        start_moved_host(&port, &describe, binding, &model).await
    }

    fn scope_changed(&self) {
        crate::scope_owner::scope_set_changed();
    }

    async fn resume(&self, binding: &RunnerHeadBinding) -> Result<bool, MoveError> {
        // Runs at activation too, before the residence is live (see `adopt`).
        let (port, _, describe) = self.move_runner_port(binding, true).await?;
        RunnerHeadStartBackend::sync_binding(self)
            .await
            .map_err(|err| unavailable(err.message))?;
        find_archived_chat(&port, binding, starts_host(&describe)).await
    }

    async fn activated(&self, binding: &RunnerHeadBinding) {
        RunnerHeadStartBackend::register(self, binding).await;
    }

    async fn refreshed_after_restore(&self, binding: &RunnerHeadBinding) {
        if let Err(error) = self
            .refresh_runner_head(&binding.agent_id, None, false, false)
            .await
        {
            tracing::warn!(agent_id=%binding.agent_id, code=%error.code, "restored head: sending the recomposed plan failed; the next plan refresh sends it");
        }
    }
}

/// Why this computer can't take the Fonso: `module` isn't here to do its `part`.
/// Only a module that is still starting is worth the wait (`busy` is repeated). For
/// every other one the refusal is final, so the Fonso goes on at once where it was,
/// instead of standing closed on both computers until somebody installs the module.
/// Both computers show the sentence, so it can't say "here".
fn module_absent(
    agent: &str,
    code: &str,
    modules: &[Value],
    module: &str,
    part: &str,
) -> MoveError {
    let entry = modules.iter().find(|entry| entry["module_id"] == module);
    let state = entry.map(|entry| entry["state"].as_str().unwrap_or("running"));
    let name = plugin_title(module);
    let starting = matches!(state, Some("starting" | "restarting"))
        || entry.is_some_and(|entry| entry["ready"] == false && state == Some("running"))
        // An older service lists only what runs, so a module that is starting is
        // missing there, too.
        || !modules.iter().any(|entry| entry["state"].is_string());
    if starting {
        return incoming::busy(
            agent,
            code,
            format!("{name} doesn't run yet on the computer that this Fonso goes to. {part} It goes on by itself once {name} runs there."),
        );
    }
    let turned_off = state == Some("disabled")
        || state != Some("running")
            && entry.is_some_and(|entry| entry["configured_enabled"] == false);
    let (kind, problem, remedy) = match state {
        None => ("not_installed", "isn't installed", "Install it"),
        Some(_) if turned_off => ("switched_off", "is switched off", "Switch it on"),
        Some("running") => ("too_old", "is too old", "Update it"),
        Some(_) => ("not_running", "doesn't run", "Start it"),
    };
    let mut refusal = MoveError::with_participant_failed_detail(
        ParticipantFailedDetail::new(format!("{code}:{module}")),
        format!("{name} {problem} on the computer that this Fonso should go to. {part} {remedy} there, then try again. The Fonso stays as it was."),
    );
    // Agents and Projects keeps the detail with the move, where the apps read the cause.
    if let Some(detail) = &mut refusal.detail {
        let cause = prefrontal_core::causes::moves::move_part_missing(module, &name, kind);
        prefrontal_base::cause_answer::add_to(detail, [cause]);
    }
    refusal
}

/// A plugin that isn't installed here has no title here either, so its id stands in:
/// `word-guard` becomes `Word Guard`.
fn plugin_title(module: &str) -> String {
    let title = prefrontal_base::harness_move::module_title(module);
    if title != module {
        return title.to_owned();
    }
    let words = module.split('-').map(|word| {
        let mut letters = word.chars();
        letters
            .next()
            .map(|first| first.to_uppercase().chain(letters).collect::<String>())
            .unwrap_or_default()
    });
    words.collect::<Vec<_>>().join(" ")
}

pub fn check_move_providers(
    header: &MoveHeader,
    modules: &[Value],
) -> Result<std::collections::BTreeSet<String>, MoveError> {
    let listed = |name: &str| {
        modules
            .iter()
            .find(|module| module["module_id"].as_str() == Some(name))
    };
    if listed(&header.runner_module).is_none() {
        return Err(module_absent(
            &header.agent_id,
            "move_runner_missing",
            modules,
            &header.runner_module,
            "This Fonso's chat runs on it.",
        ));
    }
    let mut missing = std::collections::BTreeSet::new();
    for provider in &header.providers {
        let name = &provider.module;
        if prefrontal_core::is_self(name.as_str()) {
            continue;
        }
        let available = match provider.item {
            MovePlanItem::Tool => {
                crate::fetch_plan::preflight::catalog_claims_tool_provider(modules, name)
            }
            MovePlanItem::Compaction => {
                listed(name).is_some_and(crate::fetch_plan::context_provider::claims)
            }
            MovePlanItem::StepTransform => listed(name).is_some_and(|entry| {
                entry["capabilities"]["provides"]
                    .as_array()
                    .is_some_and(|roles| {
                        roles.iter().any(|role| {
                            role == crate::fetch_plan::step_transform::STEP_TRANSFORM_PROVIDES
                        })
                    })
            }),
            MovePlanItem::SystemText => listed(name).is_some(),
        };
        if !available {
            if matches!(provider.item, MovePlanItem::Tool) {
                if let Some(capabilities) = &provider.mandatory_capabilities {
                    if capabilities.is_empty() {
                        missing.insert(name.clone());
                        continue;
                    }
                    return Err(module_absent(
                        &header.agent_id,
                        "move_provider_missing",
                        modules,
                        name,
                        &format!(
                            "This Fonso's persona requires it for {}.",
                            capabilities.join(", ")
                        ),
                    ));
                }
            }
            return Err(module_absent(
                &header.agent_id,
                "move_provider_missing",
                modules,
                name,
                match provider.item {
                    MovePlanItem::Tool => "This Fonso uses its tools.",
                    MovePlanItem::SystemText => "It writes a part of this Fonso's instructions.",
                    MovePlanItem::StepTransform => "This Fonso's messages go through it.",
                    MovePlanItem::Compaction => "It keeps this Fonso's history.",
                },
            ));
        }
    }
    Ok(missing)
}
