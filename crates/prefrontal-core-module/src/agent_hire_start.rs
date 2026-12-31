use std::collections::HashMap;
use std::future::Future;
use std::path::Path;

use cortexkit_role_llm_runner::errors::FETCH_UNAVAILABLE;
use prefrontal_base::agent_hire::{
    failed, try_lock_hire_request, HireCheckFailure, HireChecks, HireHarness,
};
use prefrontal_core_store::agent_registry::ResidenceState;
use prefrontal_core_store::hire_request::{
    DeferredCatalogHire, HireFailure, HireLaunch, HirePlacement, HireReply, HireRequest, HireStep,
    ROOTLESS_WORKSPACE_UNAVAILABLE,
};
use prefrontal_core_store::inbox::{CoreNotice, CoreNoticeOutcome, InboxTarget};
use prefrontal_core_store::runner_head::RunnerHeadBinding;
use serde_json::{json, Value};
use subc_protocol::ErrorBody;

use crate::clock::now_ms;
use crate::fetch_plan::required::{Unserved, UNSERVED_CODE};
use crate::inbox::runner_head::{verdict, Verdict};
use crate::manager_runtime::ManagerRuntime;
use crate::runner_head::{refuses_the_model, PROVIDER_LATE};
use crate::runner_head_runtime::start_plan::CONFIGURATION_CHANGED;
use crate::runner_head_runtime::RunnerHeadStartBackend;

pub const SUPERVISOR_NOTICE_FAMILY: &str = "hire_supervisor";

mod default_pack;
mod persona;
mod workspace;

#[cfg(feature = "test-support")]
pub mod sample_runner;

pub struct CatalogHireRetryDeadline {
    pub at: i64,
    failures: u32,
}

impl CatalogHireRetryDeadline {
    pub fn due(at: i64) -> Self {
        Self { at, failures: 0 }
    }

    pub fn after_first_failure(now: i64) -> Self {
        Self::due(now).after_failure(now)
    }

    pub fn after_failure(&self, now: i64) -> Self {
        const MAX_DELAY_MS: i64 = 10 * 60 * 1_000;
        let delay = (1_000_i64 << self.failures).min(MAX_DELAY_MS);
        Self {
            at: now.saturating_add(delay),
            failures: (self.failures + 1).min(10),
        }
    }
}

/// The first message of a new agent's chat. It starts a turn before the person has
/// written anything, so it says what that turn is for: without it a model looks for
/// work by itself and finds some, such as an old list of tasks in the project.
fn hire_note(proposer: Option<&str>, supervisor: Option<&str>) -> String {
    let mut note = match proposer {
        Some(proposer) => {
            format!("The operator approved your hire, proposed by Fonso {proposer}.")
        }
        None => "Your operator hired you as a Fonso.".to_owned(),
    };
    if let Some(supervisor) = supervisor {
        note.push_str(&format!(" You report to Fonso {supervisor}."));
    }
    let mut agents: Vec<_> = supervisor.into_iter().chain(proposer).collect();
    agents.dedup();
    note.push_str(&match agents[..] {
        [] => " Greet them in one or two sentences and wait for their first message.".to_owned(),
        [agent] => format!(" Greet the operator in one or two sentences and wait for your first task, from them or from Fonso {agent}."),
        _ => " Greet the operator in one or two sentences and wait for your first task, from them or from one of these Fonsos.".to_owned(),
    });
    note.push_str(" Until then, don't look for work, and don't change anything.");
    note
}

impl ManagerRuntime {
    /// Finish an admitted hire while its caller holds the request-key lock.
    /// A proposer is supplied only by the runner for an approved proposal.
    pub async fn finish_hire(
        &self,
        request: HireRequest,
        checks: &dyn HireChecks,
        proposer: Option<&str>,
    ) -> HireReply {
        self.finish_hire_using(
            request,
            checks,
            proposer,
            self,
            |binding, note| async move { self.runner_head_send_for_hire(&binding, note).await },
        )
        .await
    }

    pub async fn finish_hire_using<F, Fut>(
        &self,
        mut request: HireRequest,
        checks: &dyn HireChecks,
        proposer: Option<&str>,
        backend: &dyn RunnerHeadStartBackend,
        send: F,
    ) -> HireReply
    where
        F: FnOnce(RunnerHeadBinding, Value) -> Fut,
        Fut: Future<Output = Result<Value, ErrorBody>>,
    {
        if let Some(reply) = request.terminal_reply() {
            return reply.clone();
        }
        let Some(agent) = request.agent_id.clone() else {
            return HireReply::refused("store_error");
        };
        let Some(launch) = request.launch.clone() else {
            return HireReply::refused("store_error");
        };
        if request.last_completed_step == Some(HireStep::C)
            && request
                .params
                .pointer("/persona/package")
                .and_then(Value::as_str)
                .is_some_and(|package| !package.starts_with("local:"))
            // The catalog took the approved persona away and left the default one in
            // the configuration. Don't wait for that one: step D refuses to start it.
            && !matches!(
                self.store.replaced_hire_persona(&request.request_key),
                Ok(Some(_))
            )
        {
            let unready = self
                .check_configured_head_ready(&agent)
                .is_err_and(|error| {
                    matches!(
                        error.code.as_str(),
                        "hire_in_progress" | "persona_not_ready"
                    )
                });
            let pending = if unready {
                self.store
                    .agent_configuration(&agent)
                    .ok()
                    .flatten()
                    .filter(|row| !row.autonomy_only)
                    .map(|row| row.persona_id)
                    .filter(|id| id.starts_with('@'))
            } else {
                None
            };
            // Freeze the deferred notice choice before sending it. After a restart,
            // material may already be ready, but the inbox must see the same notice.
            match self.store.prepare_deferred_catalog_hire_start(
                &request.request_key,
                &agent,
                pending.as_deref(),
                proposer,
            ) {
                Ok(true) => {
                    if let Err(code) =
                        self.notice_hire_supervisor_with_state(&request, &agent, proposer, true)
                    {
                        return failed(&self.store, &request, HireStep::D, code, Some(agent));
                    }
                    let result = self
                        .store
                        .defer_catalog_hire_start(&request.request_key, &agent, now_ms())
                        .unwrap_or_else(|_| HireReply::refused("store_error"));
                    checks.request_hire_install_read();
                    return result;
                }
                Ok(false) => (),
                Err(_) => return HireReply::refused("store_error"),
            }
        }
        let mut send = Some(send);
        loop {
            let (step, fallback) = match request.last_completed_step {
                Some(HireStep::C) => (HireStep::D, "start_failed"),
                Some(HireStep::D) => (HireStep::E, "note_failed"),
                Some(HireStep::E) => (HireStep::F, "notice_failed"),
                Some(HireStep::F) => {
                    match self
                        .store
                        .abandon_retired_hire_request(&request.request_key, now_ms())
                    {
                        Ok(Some(reply)) => return reply,
                        Ok(None) => (),
                        Err(error) => {
                            tracing::warn!(%error, "could not confirm the hire is still live");
                            return HireReply::refused("store_error");
                        }
                    }
                    let reply = HireReply::Started { agent_id: agent };
                    return match self.store.record_hire_reply(
                        &request.request_key,
                        &reply,
                        now_ms(),
                    ) {
                        Ok(()) => {
                            self.seed_hire_default_pack(&request);
                            reply
                        }
                        Err(error) => {
                            tracing::warn!(%error, "could not record the hire's started reply");
                            HireReply::refused("store_error")
                        }
                    };
                }
                _ => return HireReply::refused("store_error"),
            };
            let fail = |failure: HireFailure| {
                failed(&self.store, &request, step, failure, Some(agent.clone()))
            };
            match self
                .store
                .abandon_retired_hire_request(&request.request_key, now_ms())
            {
                Ok(Some(reply)) => return reply,
                Ok(None) => (),
                Err(error) => {
                    tracing::warn!(%error, "could not check whether the hire's agent retired");
                    return fail(fallback.into());
                }
            }
            let effect = match step {
                HireStep::D => {
                    self.start_hire(&request, &agent, &launch, checks, backend)
                        .await
                }
                HireStep::E => {
                    self.send_hire_note(
                        &request,
                        &agent,
                        &launch,
                        checks,
                        proposer,
                        send.take().expect("only step E sends the hire note"),
                    )
                    .await
                }
                HireStep::F => self
                    .notice_hire_supervisor(&request, &agent, proposer)
                    .map_err(HireFailure::from),
                _ => unreachable!("only steps D through F have effects here"),
            };
            if let Err(failure) = effect {
                return fail(failure);
            }
            match self
                .store
                .checkpoint_hire_step(&request.request_key, step, &agent, now_ms())
            {
                Ok(checkpoint) => request = checkpoint,
                Err(error) => {
                    tracing::warn!(%error, ?step, "could not checkpoint the hire step");
                    return fail(fallback.into());
                }
            }
        }
    }

    /// Returns the next deferred hire retry deadline, if any.
    pub async fn resume_deferred_catalog_hires(
        &self,
        checks: &dyn HireChecks,
        retries: &mut HashMap<String, CatalogHireRetryDeadline>,
    ) -> Option<i64> {
        let now = now_ms();
        if let Some(deadline) = self.store.automatic_work_wait_until(now) {
            return Some(deadline.min(now.saturating_add(5_000)));
        }
        let Ok(requests) = self.store.deferred_catalog_hire_starts() else {
            return Some(CatalogHireRetryDeadline::after_first_failure(now).at);
        };
        self.resume_deferred_catalog_hires_using(
            checks,
            self,
            |binding, note| async move { self.runner_head_send_for_hire(&binding, note).await },
            retries,
            now_ms,
            requests,
        )
        .await
    }

    async fn resume_deferred_catalog_hires_using<F, Fut>(
        &self,
        checks: &dyn HireChecks,
        backend: &dyn RunnerHeadStartBackend,
        send: F,
        retries: &mut HashMap<String, CatalogHireRetryDeadline>,
        now: impl Fn() -> i64,
        requests: Vec<DeferredCatalogHire>,
    ) -> Option<i64>
    where
        F: Fn(RunnerHeadBinding, Value) -> Fut,
        Fut: Future<Output = Result<Value, ErrorBody>>,
    {
        retries.retain(|key, _| requests.iter().any(|hire| &hire.request.request_key == key));
        for DeferredCatalogHire {
            request,
            proposer,
            failed_attempts,
            ..
        } in requests
        {
            let key = &request.request_key;
            let deadline = retries.entry(key.clone()).or_insert_with(|| {
                if failed_attempts > 0 {
                    // A previous process already tried this hire.
                    CatalogHireRetryDeadline::after_first_failure(now())
                } else {
                    CatalogHireRetryDeadline::due(now())
                }
            });
            if deadline.at > now() {
                continue;
            }
            if self
                .try_deferred_catalog_hire(&request, proposer.as_deref(), checks, backend, &send)
                .await
            {
                *deadline = deadline.after_failure(now());
            } else {
                retries.remove(key);
            }
        }
        retries.values().map(|deadline| deadline.at).min()
    }

    /// Returns whether this hire needs a timed retry.
    async fn try_deferred_catalog_hire<F, Fut>(
        &self,
        request: &HireRequest,
        proposer: Option<&str>,
        checks: &dyn HireChecks,
        backend: &dyn RunnerHeadStartBackend,
        send: F,
    ) -> bool
    where
        F: FnOnce(RunnerHeadBinding, Value) -> Fut,
        Fut: Future<Output = Result<Value, ErrorBody>>,
    {
        let key = &request.request_key;
        let Some(_lock) = try_lock_hire_request(key) else {
            return true;
        };
        match self.store.active_computer_replacement() {
            Ok(Some(_)) => return false,
            Err(_) => return true,
            Ok(None) => (),
        }
        let (Some(agent), Some(launch)) = (&request.agent_id, &request.launch) else {
            return false;
        };
        match self.store.get_agent_row(agent) {
            Err(_) => return true,
            Ok(row) if row.as_ref().is_none_or(|row| row.terminal.is_some()) => {
                return self.store.finish_deferred_catalog_hire(key, true).is_err();
            }
            _ => {}
        }
        let (package, retracted) = match self.store.deferred_catalog_hire_persona(key, agent) {
            Ok(Some(current)) => current,
            Ok(None) => return false,
            Err(_) => return true,
        };
        let result = if retracted {
            Err((HireStep::D, persona::persona_retracted(&package)))
        } else {
            match self.check_configured_head_ready(agent) {
                // Catalog changes wake deferred hires when the fence clears or the persona is published.
                Err(error) => {
                    return !matches!(
                        error.code.as_str(),
                        "hire_in_progress" | "persona_not_ready"
                    )
                }
                Ok(()) => match self
                    .start_hire(request, agent, launch, checks, backend)
                    .await
                {
                    Err(failure) => Err((HireStep::D, failure)),
                    Ok(()) => {
                        match self.store.active_computer_replacement() {
                            Ok(Some(_)) => return false,
                            Err(_) => return true,
                            Ok(None) => (),
                        }
                        self.send_hire_note(request, agent, launch, checks, proposer, send)
                            .await
                            .map_err(|failure| (HireStep::E, failure))
                    }
                },
            }
        };
        let Err((step, failure)) = result else {
            let saved = self.store.finish_deferred_catalog_hire(key, false).is_ok();
            if saved {
                self.seed_hire_default_pack(request);
            }
            return !saved;
        };
        let terminal = !HireReply::failed(step, failure.clone(), None).is_retryable();
        match self.store.record_deferred_catalog_hire_failure(
            key,
            agent,
            step,
            &failure,
            terminal,
            (failure.code == "persona_retracted").then_some(package.as_str()),
            now_ms(),
        ) {
            Ok(proposer) => {
                if let Some(proposer) = proposer {
                    self.kick_hire_outcome(&proposer);
                }
                !terminal
            }
            Err(error) => {
                tracing::warn!(%error, %agent, "could not record deferred hire failure");
                true
            }
        }
    }

    async fn start_hire(
        &self,
        request: &HireRequest,
        agent: &str,
        launch: &HireLaunch,
        checks: &dyn HireChecks,
        backend: &dyn RunnerHeadStartBackend,
    ) -> Result<(), HireFailure> {
        let launch = self.effective_hire_launch(request, agent, launch, "start_failed")?;
        let launch = launch.as_ref();
        let done = self.hire_binding_done(agent, launch)?;
        if let Some(binding) = done {
            if binding.adopted_at_ms.is_none() {
                backend.register(&binding).await;
            }
            return Ok(());
        }

        let harness = HireHarness::parse(&launch.harness).ok_or("harness_not_supported")?;
        if harness.runner_module() != launch.runner_module {
            return Err("harness_not_supported".into());
        }
        let model = serde_json::from_value(launch.model.clone()).map_err(|_| "start_failed")?;
        if !checks
            .model_offered(harness, &model)
            .await
            .map_err(|error| {
                tracing::warn!(%error, "could not recheck the hire's model offer");
                "start_failed"
            })?
        {
            return Err("model_not_offered".into());
        }
        self.recheck_hire_folder(request, launch, "start_failed", checks)
            .await?;
        self.require_hire_persona(request, "start_failed")?;
        let result = self
            .runner_head_start_inner(
                json!({
                    "agent_id": agent,
                    "runner_module": launch.runner_module,
                    "project_root": launch.bound_folder,
                    "harness": launch.harness,
                    "model": launch.model,
                }),
                backend,
                Some(&request.request_key),
            )
            .await;
        match result {
            Ok(_) => Ok(()),
            Err(error) if error.code == "runner_head_already_bound" => {
                let binding = self
                    .hire_binding_done(agent, launch)?
                    .ok_or("start_failed")?;
                if binding.adopted_at_ms.is_none() {
                    backend.register(&binding).await;
                }
                Ok(())
            }
            Err(error) => {
                tracing::warn!(code = %error.code, "could not start the hired agent's chat");
                let folder_exists = Path::new(&launch.bound_folder).is_dir();
                let code = start_failure_code(&error, folder_exists);
                Err(HireFailure {
                    code: code.into(),
                    detail: start_refusal_detail(&error),
                })
            }
        }
    }

    fn hire_binding_done(
        &self,
        agent: &str,
        launch: &HireLaunch,
    ) -> Result<Option<RunnerHeadBinding>, &'static str> {
        fn store_error(error: impl std::fmt::Display) -> &'static str {
            tracing::warn!(%error, "could not inspect the hire's chat binding");
            "start_failed"
        }
        let Some(binding) = self
            .store
            .runner_head_binding(agent)
            .map_err(store_error)?
            .filter(|binding| launch_matches_binding(launch, binding))
        else {
            return Ok(None);
        };
        let residence_matches = self
            .store
            .get_agent_row(agent)
            .map_err(store_error)?
            .filter(|agent| agent.terminal.is_none())
            .and_then(|agent| agent.residence)
            .is_some_and(|residence| {
                residence.state == ResidenceState::Live
                    && residence.harness.as_str() == binding.harness
                    && serde_json::from_str::<Value>(&residence.address_json)
                        .ok()
                        .is_some_and(|address| {
                            address["session"].as_str() == Some(&binding.native_session)
                        })
            });
        if residence_matches
            && (binding.adopted_at_ms.is_some()
                || self
                    .store
                    .typed_runner_head_first_send(&binding)
                    .map_err(store_error)?
                    .is_some_and(|first| first.is_awaiting(&binding)))
        {
            return Ok(Some(binding));
        }
        Ok(None)
    }

    async fn recheck_hire_folder(
        &self,
        request: &HireRequest,
        launch: &HireLaunch,
        fallback: &'static str,
        checks: &dyn HireChecks,
    ) -> Result<(), &'static str> {
        let bound = &launch.bound_folder;
        match &request.placement {
            HirePlacement::Head(project) | HirePlacement::Hiree(project)
                if workspace::froze_rootless(request) =>
            {
                if !self.store.project_is_rootless(project).map_err(|error| {
                    tracing::warn!(%error, "could not read the hire's current placement");
                    fallback
                })? {
                    return Err("placement_root_changed");
                }
                Path::new(bound)
                    .is_dir()
                    .then_some(())
                    .ok_or("folder_missing")
            }
            HirePlacement::WorkspaceHead(workspace) => self
                .approved_workspace_start_root(workspace, Some(bound))
                .await
                .map(|_| ())
                .map_err(|error| match error.code.as_str() {
                    "placement_root_changed" => "placement_root_changed",
                    "workspace_root_unset" => "workspace_root_unset",
                    "workspace_root_not_approved" => "workspace_root_not_approved",
                    "workspace_root_not_on_this_computer" => "workspace_root_not_on_this_computer",
                    _ => fallback,
                }),
            HirePlacement::Head(project) | HirePlacement::Hiree(project) => {
                let placement = self.store.agent_placement_snapshot().map_err(|error| {
                    tracing::warn!(%error, "could not read the hire's current placement");
                    fallback
                })?;
                if !placement.is_some_and(|snapshot| {
                    snapshot.projects.iter().any(|entry| {
                        &entry.project_id == project
                            && prefrontal_base::agent_hire::folder::matching_project_root(
                                entry, bound,
                            )
                            .is_some()
                    })
                }) {
                    return Err("placement_root_changed");
                }
                let path = Path::new(bound);
                if !path.is_absolute() || !path.is_dir() {
                    return Err("folder_missing");
                }
                checks
                    .require_project_folder_approval(project, bound)
                    .await
                    .map_err(|error| match error {
                        HireCheckFailure::Refused(code) => code,
                        HireCheckFailure::Unavailable => fallback,
                    })
            }
        }
    }

    async fn send_hire_note<F, Fut>(
        &self,
        request: &HireRequest,
        agent: &str,
        launch: &HireLaunch,
        checks: &dyn HireChecks,
        proposer: Option<&str>,
        send: F,
    ) -> Result<(), HireFailure>
    where
        F: FnOnce(RunnerHeadBinding, Value) -> Fut,
        Fut: Future<Output = Result<Value, ErrorBody>>,
    {
        use crate::llm_runner_consumer::{RunnerSendWait, SpendingWait};
        let initial_id = format!("hire-note:{}", request.request_key);
        let launch = self.effective_hire_launch(request, agent, launch, "note_failed")?;
        let launch = launch.as_ref();
        let binding = self
            .store
            .runner_head_binding(agent)
            .map_err(|error| {
                tracing::warn!(%error, "could not read the binding for the hire note");
                "note_failed"
            })?
            .filter(|binding| launch_matches_binding(launch, binding))
            .ok_or("note_failed")?;
        let first = self
            .store
            .typed_runner_head_first_send(&binding)
            .map_err(|error| {
                tracing::warn!(%error, "could not read the recorded hire note");
                "note_failed"
            })?;
        let is_hire_note = |id: &str| {
            id == initial_id
                || id
                    .strip_prefix(&initial_id)
                    .is_some_and(|tail| tail.starts_with(":spend-check:"))
        };
        if first
            .as_ref()
            .and_then(|first| first.final_unknown_send_id.as_deref())
            .is_some_and(is_hire_note)
        {
            return Ok(());
        }
        let saved_id = first
            .and_then(|first| first.send_id)
            .filter(|id| is_hire_note(id));
        if saved_id.is_none() && binding.adopted_at_ms.is_none() {
            // A Broca start only reserves its chat. The note can still create
            // the session, so recheck the folder before recording that send.
            self.recheck_hire_folder(request, launch, "note_failed", checks)
                .await?;
            if binding.is_pending_broca_start() {
                self.require_hire_persona(request, "note_failed")?;
            }
        }
        let send_id = saved_id.unwrap_or_else(|| initial_id.clone());
        let prompt = hire_note(proposer, request.supervisor_agent_id.as_deref());
        let reply = send(
            binding.clone(),
            json!({"send_id": send_id, "prompt": prompt, "model": launch.model}),
        )
        .await;
        if reply
            .as_ref()
            .is_err_and(|body| body.code == crate::llm_runner_consumer::SEND_OUTCOME_UNKNOWN)
        {
            self.store
                .end_unknown_runner_head_first_send(&binding, &send_id)
                .map_err(|_| HireFailure::from("note_failed"))?;
            return Ok(());
        }
        let unavailable = |wait| {
            HireFailure {
            code: "note_failed".into(),
            detail: Some(match wait {
                SpendingWait::CheckUnavailable => "Spending limits can't be checked right now, so the new Fonso's first message waits. It goes out by itself.",
                SpendingWait::Unsettled => "Earlier spending is still being added up, so the new Fonso's first message waits. It goes out by itself.",
            }.into()),
        }
        };
        if let Ok(value) = &reply {
            if value["delivered"].is_null() {
                if let Some(wait) =
                    RunnerSendWait::from_pending(value).and_then(|wait| wait.spending_wait())
                {
                    return Err(unavailable(wait));
                }
                if let Some(wait) = SpendingWait::from_undelivered_send(value) {
                    let next = format!(
                        "{initial_id}:spend-check:{}",
                        blake3::hash(send_id.as_bytes()).to_hex()
                    );
                    if let Err(error) = self.store.renew_undelivered_hire_note(
                        &binding,
                        &request.request_key,
                        &send_id,
                        &next,
                    ) {
                        tracing::warn!(%error, "could not renew the undelivered hire note");
                    }
                    return Err(unavailable(wait));
                }
            }
        } else if let Some(wait) = reply
            .as_ref()
            .err()
            .and_then(|error| SpendingWait::from_code(&error.code))
        {
            return Err(unavailable(wait));
        }
        match verdict(&reply) {
            Verdict::Landed => Ok(()),
            Verdict::Refused(error) | Verdict::Unknown(error) => {
                tracing::warn!(%error, "could not confirm admission of the hire note");
                Err(HireFailure {
                    code: "note_failed".into(),
                    detail: reply.as_ref().err().and_then(start_refusal_detail),
                })
            }
        }
    }

    pub fn notice_hire_supervisor(
        &self,
        request: &HireRequest,
        agent: &str,
        proposer: Option<&str>,
    ) -> Result<(), &'static str> {
        self.notice_hire_supervisor_with_state(request, agent, proposer, false)
    }

    fn notice_hire_supervisor_with_state(
        &self,
        request: &HireRequest,
        agent: &str,
        proposer: Option<&str>,
        waiting: bool,
    ) -> Result<(), &'static str> {
        if !matches!(request.placement, HirePlacement::Hiree(_)) {
            return Ok(());
        }
        let supervisor = request
            .supervisor_agent_id
            .as_deref()
            .ok_or("notice_failed")?;
        let edited_proposer = if request.params["proposal"].is_string() {
            self.store
                .edited_hire_proposer(&request.request_key)
                .map_err(|error| {
                    tracing::warn!(%error, "could not read the edited hire's proposer");
                    "notice_failed"
                })?
        } else {
            None
        };
        if Some(supervisor) == proposer.or(edited_proposer.as_deref()) {
            // A supervising proposer receives the approval's outcome notice instead.
            return Ok(());
        }
        let name = request.params["name"].as_str().ok_or("notice_failed")?;
        let dropped = self
            .store
            .dropped_hire_configuration(&request.request_key)
            .map_err(|_| "notice_failed")?
            .unwrap_or_default();
        let notice = CoreNotice {
            family: SUPERVISOR_NOTICE_FAMILY,
            idempotency_key: format!("hire-notice:{}", request.request_key),
            text: if self
                .store
                .catalog_hire_selection_lost(&request.request_key)
                .map_err(|_| "notice_failed")?
            {
                format!("{name} ({agent}) has started on the default persona, because the persona you chose was not available. It reports to you.")
            } else if waiting {
                format!("{name} ({agent}) is hired and waits for its persona to arrive from the catalog. It starts then and reports to you.")
            } else if !dropped.is_empty() {
                format!(
                    "{name} ({agent}) has started and reports to you. These configuration changes were not available and were left out: {}.",
                    dropped.join(", ")
                )
            } else {
                format!("{name} ({agent}) has started and reports to you.")
            },
            read_more: "agent.details".into(),
            source: json!({"agent_id": agent}),
            template: None,
            slots: Default::default(),
            replace_key: None,
            attention: cortexkit_role_agent_inbox::post::Attention::Wake,
        };
        // The inbox checks the notice's idempotency key before inserting it.
        match self.store.inbox_insert_core_notice(
            &InboxTarget::Head(supervisor.into()),
            &notice,
            now_ms(),
        ) {
            Ok(CoreNoticeOutcome::Inserted { .. }) => {
                self.inbox.kick_runner_head_inbox(supervisor);
                Ok(())
            }
            other => {
                tracing::warn!(?other, "could not insert the hire's supervisor notice");
                Err("notice_failed")
            }
        }
    }
}

/// The reason that a hire keeps for a refused first start.
fn start_failure_code(error: &ErrorBody, folder_exists: bool) -> &'static str {
    match error.code.as_str() {
        "runner_head_host_start_unadvertised" | "runner_head_adopt_unadvertised" => {
            "runner_unsupported"
        }
        "runner_head_unsupported_harness" => "harness_not_supported",
        "persona_not_ready" => "persona_not_ready",
        "runner_head_residence_busy" | "runner_busy" | "busy" => "runner_busy",
        "runner_head_not_sent" | "module_unavailable" | "transport_failure" => "runner_unavailable",
        "placement_root_changed" => "placement_root_changed",
        ROOTLESS_WORKSPACE_UNAVAILABLE => ROOTLESS_WORKSPACE_UNAVAILABLE,
        "root_not_approved" => "folder_not_approved",
        "invalid_params" if !folder_exists => "folder_missing",
        "workspace_root_unset" => "workspace_root_unset",
        "workspace_root_not_approved" => "workspace_root_not_approved",
        "workspace_root_not_on_this_computer" => "workspace_root_not_on_this_computer",
        _ if refuses_the_model(error.detail.as_ref()) => "model_not_offered",
        _ => "start_failed",
    }
}

/// Why the start or the first message was refused, when a person can do something
/// about it: a module that the persona needs doesn't serve it, a module didn't
/// answer while the plan was composed or the runner read it, or what the plan is
/// composed from didn't come to rest. It holds no advice, because each reader adds
/// its own.
fn start_refusal_detail(error: &ErrorBody) -> Option<String> {
    match error.code.as_str() {
        UNSERVED_CODE => Some(Unserved::refusal_reason(error)),
        PROVIDER_LATE | FETCH_UNAVAILABLE => {
            let provider = error.detail.as_ref()?["provider"].as_str()?;
            Some(format!("The {provider} module didn't answer in time."))
        }
        CONFIGURATION_CHANGED => Some(
            "This Fonso's persona or packages kept changing while its chat was being prepared."
                .into(),
        ),
        _ => None,
    }
}

fn launch_matches_binding(launch: &HireLaunch, binding: &RunnerHeadBinding) -> bool {
    launch.runner_module == binding.runner_module
        && launch.harness == binding.harness
        && launch.bound_folder == binding.project_root
        && launch.model == binding.model
}

#[cfg(test)]
mod hire_note_tests {
    use super::hire_note;

    #[test]
    fn a_new_agent_is_told_to_greet_and_wait() {
        assert_eq!(
            hire_note(None, None),
            "Your operator hired you as a Fonso. Greet them in one or two sentences and \
             wait for their first message. Until then, don't look for work, and don't \
             change anything."
        );
        assert_eq!(
            hire_note(Some("agent_a"), Some("agent_a")),
            "The operator approved your hire, proposed by Fonso agent_a. You report to \
             Fonso agent_a. Greet the operator in one or two sentences and wait for your \
             first task, from them or from Fonso agent_a. Until then, don't look for work, \
             and don't change anything."
        );
        assert_eq!(
            hire_note(Some("agent_b"), Some("agent_a")),
            "The operator approved your hire, proposed by Fonso agent_b. You report to \
             Fonso agent_a. Greet the operator in one or two sentences and wait for your \
             first task, from them or from one of these Fonsos. Until then, don't look for \
             work, and don't change anything."
        );
    }
}

#[cfg(test)]
mod start_failure_tests {
    use super::start_failure_code;
    use subc_protocol::ErrorBody;

    #[test]
    fn a_start_refused_for_its_model_keeps_that_as_the_reason() {
        let recorded = include_str!(
            "../../../test-vectors/thalamus-model-unavailable-v1.1/plan-unsupported-model.json"
        );
        let error: ErrorBody = serde_json::from_str(recorded).unwrap();
        assert_eq!(start_failure_code(&error, true), "model_not_offered");
        assert_eq!(start_failure_code(&error, false), "folder_missing");
        let other = ErrorBody::new("invalid_params", "The plan is malformed.");
        assert_eq!(start_failure_code(&other, true), "start_failed");
    }
}
