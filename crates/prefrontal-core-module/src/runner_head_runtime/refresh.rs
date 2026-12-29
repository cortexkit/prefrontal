use super::*;
use crate::runner_head_refresh::{PlanWait, Policy};

pub(super) enum RefreshMode<'a> {
    Standard,
    FreePoints,
    ApplyNow,
    NextView,
    Watched {
        compositions: &'a plan_refresh::Compositions,
        /// Set when the refresh succeeds, for the owner of `compositions` to record.
        observation: &'a mut Option<plan_refresh::Observation>,
    },
}

impl ManagerRuntime {
    pub(super) fn head_plan_wait(&self) -> PlanWait {
        PlanWait::from_settings(
            &self
                .core_config_files()
                .user_effective()
                .unwrap_or_default(),
        )
    }

    pub(crate) async fn refresh_runner_head(
        &self,
        agent_id: &str,
        policy: Option<crate::runner_head_refresh::Policy>,
        flush: bool,
        enroll_compaction: bool,
    ) -> Result<crate::runner_head_refresh::RefreshOutcome, ErrorBody> {
        self.refresh_runner_head_using(
            agent_id,
            policy,
            flush,
            enroll_compaction,
            RefreshMode::Standard,
            self,
        )
        .await
    }

    pub(super) async fn refresh_runner_head_using(
        &self,
        agent_id: &str,
        policy: Option<crate::runner_head_refresh::Policy>,
        flush: bool,
        enroll_compaction: bool,
        mode: RefreshMode<'_>,
        backend: &dyn RunnerHeadStartBackend,
    ) -> Result<crate::runner_head_refresh::RefreshOutcome, ErrorBody> {
        let binding = self
            .store
            .runner_head_binding(agent_id)
            .map_err(|error| refuse("runner_head_store", error.to_string()))?
            .filter(|binding| binding.adopted_at_ms.is_some())
            .ok_or_else(|| {
                refuse(
                    "runner_head_not_adopted",
                    format!("{agent_id} is not adopted onto a runner"),
                )
            })?;
        self.admit_restored_head_work(&binding)?;
        let mut request = AdoptRequest {
            agent_id: agent_id.to_owned(),
            runner_module: binding.runner_module.clone(),
            project_root: binding.project_root.clone(),
            model: crate::runner_head::binding_model(&binding)?,
        };
        self.check_binding_residence(&binding)?;
        let target = backend.target(&request).await?;
        // The route scope wraps the whole refresh. Store the refresh future
        // on the heap so the scope doesn't enlarge the watcher's poll frames.
        let result = crate::fetch_plan::production::with_head_refresh_routes(
            self.connection_file(),
            &target.head_scope,
            prefrontal_base::heap_future::heap_future(|| async {
                if target.native_session != binding.native_session {
                    return Err(refuse(
                        "runner_head_scope_mismatch",
                        "the head has moved since adoption",
                    ));
                }
                if !declares_group(&target.describe, "session_change") {
                    return Err(refuse(
                        "runner_head_session_change_unadvertised",
                        "runner does not declare session_change; its plan will change only at the next session",
                    ));
                }
                let explicit_next_view = matches!(mode, RefreshMode::NextView);
                let binding = if explicit_next_view {
                    // Next-view support is declared by the session baseline, not role.describe.
                    // Refuse before composition or reconciliation can send a change.
                    crate::runner_head_refresh::check_next_view_flush(
                        &self.store,
                        &binding,
                        target.port.as_ref(),
                    )
                    .await?;
                    binding
                } else if declares_group(
                    &target.describe,
                    cortexkit_role_llm_runner::capabilities::HEAD_SELECTION,
                ) {
                    self.reconcile_runner_head_selection(binding, target.port.as_ref())
                        .await?
                } else {
                    binding
                };
                request.model = crate::runner_head::binding_model(&binding)?;
                // A session's compaction is fixed when it is adopted. Compose the
                // refresh with its existing compaction so a runner and context provider
                // benchmarked after adoption don't block later refreshes for other providers.
                // Only explicit operator enrolment enables compaction on a plain session.
                let compaction = enroll_compaction || !binding.plan["compaction_item"].is_null();
                let probe = self
                    .store
                    .runner_head_is_probe(agent_id)
                    .map_err(|error| refuse("runner_head_store", error.to_string()))?;
                // A catalog change arriving during composition still needs a follow-up pass.
                let sequence = match &mode {
                    RefreshMode::Watched { compositions, .. } => compositions.current_sequence(),
                    _ => None,
                };
                let plan = match backend
                    .compose_refresh(&request, &target, compaction, probe)
                    .await
                {
                    Ok(plan) => plan,
                    Err(error) => {
                        if explicit_next_view
                            || matches!(error.code.as_str(), "persona_not_ready" | "hire_in_progress")
                        {
                            return Err(error);
                        }
                        // A provider outage must not hide a runner restart failure or
                        // prevent an already accepted change from being escalated.
                        crate::runner_head_refresh::reconcile_status_only(
                            &self.store,
                            &binding,
                            target.port.as_ref(),
                            crate::clock::now_ms(),
                        )
                        .await?;
                        return Err(error);
                    }
                };
                // Hold the Fonso before its runner gets the plan, so that no turn
                // starts without a module that its persona needs.
                let missing = plan.module_hooks.missing.as_ref();
                let settle_hold = |missing| {
                    crate::module_permissions::settle_hold(&self.store, agent_id, missing)
                        .map_err(|error| refuse("runner_head_store", error.to_string()))
                };
                if missing.is_some() {
                    settle_hold(missing)?;
                }
                let outcome = crate::runner_head_refresh::refresh_composed_enrolling(
                    &self.store,
                    &binding,
                    target.port.as_ref(),
                    &plan,
                    policy,
                    flush,
                    crate::clock::now_ms(),
                    enroll_compaction,
                    match mode {
                        RefreshMode::NextView => PlanWait::EndNow,
                        RefreshMode::FreePoints => PlanWait::FreePoints,
                        _ => self.head_plan_wait(),
                    },
                    match mode {
                        RefreshMode::ApplyNow => Some(Policy::Immediately),
                        RefreshMode::NextView => Some(Policy::OnNextView),
                        _ => None,
                    },
                )
                .await
                .inspect(|_| {
                    if let (RefreshMode::Watched { observation, .. }, Some(sequence)) =
                        (mode, sequence)
                    {
                        *observation = Some(plan_refresh::Observation::of(&binding, sequence));
                    }
                })?;
                if missing.is_none() && plan.module_hooks.policy.is_some() {
                    settle_hold(None)?;
                }
                Ok(outcome)
            }),
        )
        .await;
        if result.is_ok() {
            plan_refresh::schedule::refreshed_explicitly(agent_id);
        }
        result
    }
}
