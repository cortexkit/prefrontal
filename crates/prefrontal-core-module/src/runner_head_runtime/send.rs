use super::*;
use prefrontal_core_store::runner_head::{CreatingPlan, RunnerHeadBinding};
use std::sync::atomic::{AtomicBool, Ordering};

mod cutover;

pub(super) fn first_send_pending() -> ErrorBody {
    refuse(
        "runner_head_first_send_pending",
        "The runner hasn't confirmed whether this head's first message arrived, so its start can't be replaced yet. Prefrontal keeps retrying that message; start the head again once the runner has refused it.",
    )
}

impl ManagerRuntime {
    /// Send one request into an adopted runner head's session.
    pub(crate) async fn runner_head_send(
        &self,
        agent_id: &str,
        request: Value,
    ) -> Result<Value, ErrorBody> {
        self.runner_head_send_with_context(agent_id, request, &mut None)
            .await
    }

    pub(super) async fn runner_head_send_with_context(
        &self,
        agent_id: &str,
        request: Value,
        refused_plan: &mut Option<CreatingPlan>,
    ) -> Result<Value, ErrorBody> {
        self.runner_head_send_inner(agent_id, request, refused_plan, None, None, false)
            .await
    }

    pub(super) async fn runner_head_send_catalog_inbox(
        &self,
        agent_id: &str,
        request: Value,
        refused_plan: &mut Option<CreatingPlan>,
        catalog_send_error: &mut bool,
        same_id_repeat: bool,
    ) -> Result<Value, ErrorBody> {
        let from_send = AtomicBool::new(false);
        let result = self
            .runner_head_send_inner(
                agent_id,
                request,
                refused_plan,
                None,
                Some(&from_send),
                same_id_repeat,
            )
            .await;
        *catalog_send_error = from_send.load(Ordering::Relaxed);
        result
    }

    pub(crate) async fn runner_head_send_for_hire(
        &self,
        binding: &RunnerHeadBinding,
        request: Value,
    ) -> Result<Value, ErrorBody> {
        self.runner_head_send_inner(
            &binding.agent_id,
            request,
            &mut None,
            Some(binding),
            None,
            false,
        )
        .await
    }

    async fn runner_head_send_inner(
        &self,
        agent_id: &str,
        request: Value,
        refused_plan: &mut Option<CreatingPlan>,
        hire_binding: Option<&RunnerHeadBinding>,
        catalog_send_error: Option<&AtomicBool>,
        same_id_repeat: bool,
    ) -> Result<Value, ErrorBody> {
        self.admit_fonso_send(agent_id)?;
        // Read the root and open the route under the same lock as the creating
        // send, so a replacement cannot pair its new plan with an old route.
        let (binding, guard) = self.lock_send_binding(agent_id).await?;
        self.admit_hire_send(&binding, hire_binding)?;
        if hire_binding.is_none() {
            self.admit_head_delivery(&binding).await?;
        }
        self.wake_session_hold_before_send(agent_id)
            .await
            .map_err(|error| refuse("runner_unavailable", error))?;
        let (mut port, _) = self
            .runner_head_port(
                agent_id,
                &binding.harness,
                &binding.native_session,
                Path::new(&binding.project_root),
                &binding.runner_module,
            )
            .await?;
        let describe = check_runner_head_describe(&binding.runner_module, port.describe().await)?;
        let reply = self
            .runner_head_send_locked(
                binding.clone(),
                request.clone(),
                &port,
                &describe,
                guard.is_some(),
                refused_plan,
                hire_binding.is_some(),
                catalog_send_error,
                same_id_repeat,
            )
            .await;
        if let Err(refusal) = &reply {
            if self.take_scope_frozen_by_runner(&binding, refusal)? {
                RunnerHeadStartBackend::sync_binding(self).await?;
                *refused_plan = None;
                let binding = self.send_binding(agent_id)?;
                self.admit_hire_send(&binding, hire_binding)?;
                if hire_binding.is_none() {
                    self.admit_head_delivery(&binding).await?;
                }
                let (port, _) = self
                    .runner_head_port(
                        agent_id,
                        &binding.harness,
                        &binding.native_session,
                        Path::new(&binding.project_root),
                        &binding.runner_module,
                    )
                    .await?;
                return self
                    .runner_head_send_locked(
                        binding,
                        request,
                        &port,
                        &describe,
                        guard.is_some(),
                        refused_plan,
                        hire_binding.is_some(),
                        catalog_send_error,
                        same_id_repeat,
                    )
                    .await;
            }
        }
        // The describe answer can come from the shared connection's cache. A
        // runner that restarted on another build without breaking that
        // connection refuses a member its old answer allowed: ask it again and
        // send once more, as worker sends do after such a refusal.
        if let Err(refusal) = &reply {
            if crate::llm_runner_consumer::refused_capability_field(refusal).is_some()
                && port.forget_cached_describe()
            {
                let fresh =
                    check_runner_head_describe(&binding.runner_module, port.describe().await)
                        .inspect_err(|_| *refused_plan = None)?;
                if fresh != describe {
                    *refused_plan = None;
                    let binding = self.send_binding(agent_id)?;
                    self.admit_hire_send(&binding, hire_binding)?;
                    if hire_binding.is_none() {
                        self.admit_head_delivery(&binding).await?;
                    }
                    return self
                        .runner_head_send_locked(
                            binding,
                            request,
                            &port,
                            &fresh,
                            guard.is_some(),
                            refused_plan,
                            hire_binding.is_some(),
                            catalog_send_error,
                            same_id_repeat,
                        )
                        .await;
                }
            }
        }
        reply
    }

    /// A runner keeps the scope a session was opened under and refuses sends
    /// under any other, or under an epoch it has already seen pass. A head that
    /// moved here from another computer can bring a session that names that
    /// computer's scope, or a later epoch of this one's. The runner says so only
    /// at the first send: it takes the plan that the move hands it from any
    /// scope of this module. When the refusal proves that this module opened the
    /// session, make that scope the head's here at a newer epoch, so that the
    /// refused send, which reached nothing, can go out again. Returns whether
    /// the scope changed.
    pub fn take_scope_frozen_by_runner(
        &self,
        binding: &RunnerHeadBinding,
        refusal: &ErrorBody,
    ) -> Result<bool, ErrorBody> {
        let store = |error: prefrontal_core_store::CoreStoreError| {
            refuse("runner_head_store", error.to_string())
        };
        let Some(frozen) = crate::agent_move::incoming::frozen_core_scope(refusal) else {
            return Ok(false);
        };
        let held = self
            .store
            .session_scope_for_agent(&binding.agent_id)
            .map_err(store)?;
        // With this ref and a newer epoch already presented, the refusal has
        // another cause.
        if held.is_none_or(|held| {
            held.scope_ref == frozen.scope_ref && held.scope_epoch > frozen.scope_epoch
        }) {
            return Ok(false);
        }
        let taken = self
            .store
            .adopt_frozen_head_scope(
                &binding.agent_id,
                &frozen.scope_ref,
                frozen.scope_epoch,
                crate::clock::now_ms(),
            )
            .map_err(store)?;
        if taken {
            tracing::warn!(agent_id = %binding.agent_id, scope_ref = %frozen.scope_ref,
                "took over the scope the runner keeps for this session");
            crate::scope_owner::scope_set_changed();
        }
        Ok(taken)
    }

    fn admit_hire_send(
        &self,
        binding: &RunnerHeadBinding,
        hire_binding: Option<&RunnerHeadBinding>,
    ) -> Result<(), ErrorBody> {
        if let Some(expected) = hire_binding {
            if expected.native_session != binding.native_session
                || expected.harness != binding.harness
                || expected.runner_module != binding.runner_module
                || expected.project_root != binding.project_root
                || expected.model != binding.model
            {
                return Err(refuse("runner_head_residence_changed", RESIDENCE_CHANGED));
            }
        } else if self
            .store
            .runner_head_has_unfinished_hire(&binding.agent_id, None)
            .map_err(|error| refuse("runner_head_store", error.to_string()))?
        {
            return Err(super::start_placement::hire_unfinished());
        }
        Ok(())
    }

    fn send_binding(&self, agent_id: &str) -> Result<RunnerHeadBinding, ErrorBody> {
        self.store
            .runner_head_binding(agent_id)
            .map_err(|error| refuse("runner_head_store", error.to_string()))?
            .ok_or_else(|| refuse("runner_head_not_adopted", "No runner head binding exists."))
    }

    async fn lock_send_binding(
        &self,
        agent_id: &str,
    ) -> Result<(RunnerHeadBinding, Option<tokio::sync::OwnedMutexGuard<()>>), ErrorBody> {
        let binding = self.send_binding(agent_id)?;
        if binding.harness == "broca"
            || self
                .store
                .runner_head_is_probe(agent_id)
                .map_err(|_| crate::scenario::refuse("scenario_store"))?
        {
            let sender = crate::call_keepalive::work_sender();
            let guard = crate::call_keepalive::Checkpoints::new(sender.as_deref())
                .supervise(crate::runner_head_refresh::head_lock(agent_id))
                .await
                .map_err(|_| {
                    refuse(
                        "turn_stopped",
                        "The call to the agent's runner was cancelled.",
                    )
                })?;
            Ok((self.send_binding(agent_id)?, Some(guard)))
        } else {
            Ok((binding, None))
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub async fn runner_head_send_using(
        &self,
        agent_id: &str,
        request: Value,
        port: &dyn RunnerHeadPort,
        describe: &Value,
    ) -> Result<Value, ErrorBody> {
        self.runner_head_send_using_with_context(agent_id, request, port, describe, &mut None)
            .await
    }

    #[cfg(any(test, feature = "test-support"))]
    pub async fn runner_head_send_using_with_context(
        &self,
        agent_id: &str,
        request: Value,
        port: &dyn RunnerHeadPort,
        describe: &Value,
        refused_plan: &mut Option<CreatingPlan>,
    ) -> Result<Value, ErrorBody> {
        let (binding, guard) = self.lock_send_binding(agent_id).await?;
        self.admit_hire_send(&binding, None)?;
        self.runner_head_send_locked(
            binding,
            request,
            port,
            describe,
            guard.is_some(),
            refused_plan,
            false,
            None,
            false,
        )
        .await
    }

    #[cfg(any(test, feature = "test-support"))]
    pub async fn runner_head_hire_note_using(
        &self,
        expected: &RunnerHeadBinding,
        request: Value,
        port: &dyn RunnerHeadPort,
        describe: &Value,
    ) -> Result<Value, ErrorBody> {
        let (binding, guard) = self.lock_send_binding(&expected.agent_id).await?;
        self.admit_hire_send(&binding, Some(expected))?;
        self.runner_head_send_locked(
            binding,
            request,
            port,
            describe,
            guard.is_some(),
            &mut None,
            true,
            None,
            false,
        )
        .await
    }

    #[cfg(any(test, feature = "test-support"))]
    pub async fn runner_head_catalog_send_using(
        &self,
        agent: &str,
        request: Value,
        port: &dyn RunnerHeadPort,
        describe: &Value,
    ) -> Result<Value, ErrorBody> {
        let (binding, guard) = self.lock_send_binding(agent).await?;
        self.runner_head_send_locked(
            binding,
            request,
            port,
            describe,
            guard.is_some(),
            &mut None,
            false,
            Some(&AtomicBool::new(false)),
            false,
        )
        .await
    }

    async fn runner_head_send_locked(
        &self,
        mut binding: RunnerHeadBinding,
        mut request: Value,
        port: &dyn RunnerHeadPort,
        describe: &Value,
        locked: bool,
        refused_plan: &mut Option<CreatingPlan>,
        hire_note: bool,
        catalog_send_error: Option<&AtomicBool>,
        same_id_repeat: bool,
    ) -> Result<Value, ErrorBody> {
        let agent_id = binding.agent_id.clone();
        let agent_id = agent_id.as_str();
        self.admit_fonso_send(agent_id)?;
        if let Some(session) = request
            .as_object_mut()
            .and_then(|object| object.remove("_core_scenario_session"))
        {
            if session.as_str() != Some(binding.native_session.as_str()) {
                return Err(refuse(
                    "scenario_old_session",
                    "This delivery was prepared for an earlier probe session, so it was not sent.",
                ));
            }
        }
        let current = self
            .store
            .get_agent_row(agent_id)
            .map_err(|error| refuse("runner_head_store", error.to_string()))?;
        if port.session_identity().is_some_and(|(harness, session)| {
            harness != binding.harness || session != binding.native_session
        }) {
            return Err(refuse(
                "runner_head_residence_changed",
                "This send names a session the head no longer lives in; nothing was sent.",
            ));
        }
        if !current.as_ref().is_some_and(|agent| {
            agent.terminal.is_none()
                && agent.residence.as_ref().is_some_and(|residence| {
                    residence.state == prefrontal_core_store::agent_registry::ResidenceState::Live
                        && residence.harness.as_str() == binding.harness
                        && serde_json::from_str::<Value>(&residence.address_json)
                            .ok()
                            .is_some_and(|address| {
                                address["session"].as_str() == Some(binding.native_session.as_str())
                            })
                })
        }) {
            return Err(refuse(
                "runner_head_residence_changed",
                "The runner binding no longer matches the head's live residence; nothing was sent.",
            ));
        }
        let first = self
            .store
            .typed_runner_head_first_send(&binding)
            .map_err(|error| refuse("runner_head_store", error.to_string()))?;
        let awaiting = binding.harness == "broca"
            && first
                .as_ref()
                .is_some_and(|first| first.is_awaiting(&binding));
        if binding.adopted_at_ms.is_none() && !awaiting {
            return Err(refuse(
                "runner_head_not_adopted",
                "The runner head has not been bound.",
            ));
        }
        let saved_id = first.as_ref().and_then(|first| first.send_id.as_deref());
        let send_id = request["send_id"].as_str().map(str::to_owned);
        if send_id.as_deref().is_some_and(|id| {
            first
                .as_ref()
                .and_then(|first| first.final_unknown_send_id.as_deref())
                == Some(id)
        }) {
            return Err(refuse(crate::llm_runner_consumer::SEND_OUTCOME_UNKNOWN, ""));
        }
        let inbox_attempt =
            if let Some(send_id) = send_id.as_deref().filter(|_| catalog_send_error.is_some()) {
                let attempt = self
                    .store
                    .inbox_head_send_by_id(
                        send_id.strip_suffix("-text").unwrap_or(send_id),
                        same_id_repeat || !crate::inbox::runner_head::is_person_input(&request),
                    )
                    .map_err(|error| refuse("runner_head_store", error.to_string()))?;
                if let Some(attempt) = &attempt {
                    RuntimeRunnerHeadSender::require_attempt_scope(
                        &(&binding).into(),
                        &attempt.target,
                        &attempt.address,
                        attempt.residence_epoch,
                        current
                            .as_ref()
                            .and_then(|agent| agent.residence.as_ref())
                            .map(|r| r.epoch),
                    )?;
                }
                attempt
            } else {
                None
            };
        if catalog_send_error.is_some() && inbox_attempt.is_none() {
            return Err(refuse("runner_head_catalog_dispatch_deferred", ""));
        }
        let continuation = inbox_attempt
            .as_ref()
            .map(|attempt| {
                self.store
                    .runner_head_catalog_continuation(&attempt.attempt_id)
            })
            .transpose()
            .map_err(|error| refuse("runner_head_store", error.to_string()))?
            .unwrap_or(false);
        if same_id_repeat && !awaiting {
            if let Some(projected) = inbox_attempt.as_ref().and_then(|attempt| {
                attempt
                    .wire_request
                    .as_ref()?
                    .get("_core_catalog_rpc")?
                    .get(send_id.as_deref()?)
                    .cloned()
            }) {
                return self
                    .call_catalog_inbox_send(
                        agent_id,
                        port,
                        inbox_attempt.as_ref(),
                        projected,
                        catalog_send_error,
                        same_id_repeat,
                    )
                    .await;
            }
        }
        let replay_first = saved_id.is_some() && saved_id == send_id.as_deref();
        let mut request = if let Some(saved_id) = saved_id.filter(|_| replay_first) {
            self.store
                .replay_typed_runner_head_first_send(&binding, saved_id)
                .map_err(|error| refuse("runner_head_store", error.to_string()))?
                .ok_or_else(|| refuse("runner_head_residence_changed", RESIDENCE_CHANGED))?
        } else if let Some(attempt) = &inbox_attempt {
            crate::inbox::runner_head::project_send_with_attempt(
                &self.store,
                agent_id,
                request,
                describe,
                Some(attempt),
            )?
        } else {
            crate::inbox::runner_head::project_send(&self.store, agent_id, request, describe)?
        };
        if !replay_first {
            binding = if continuation {
                crate::persona::ledger::local_upgrade::check_local_persona_available(
                    &self.store,
                    agent_id,
                )
                .map_err(|error| Self::persona_cutover_unavailable(agent_id, error))?;
                self.reload_option_binding(&binding)?
            } else {
                self.replace_retired_head_plan(binding, port, describe, locked)
                    .await?
            };
        }
        if !replay_first
            && binding.adopted_at_ms.is_some()
            && option_delivery::has_options(&binding.plan)
            && declares_group(
                describe,
                cortexkit_role_llm_runner::capabilities::SESSION_CHANGE,
            )
        {
            // Thalamus sends normally do not take the head lock. Hold it here
            // only while reading and delivering the current option selection.
            let _option_guard = if locked {
                None
            } else {
                let guard = crate::runner_head_refresh::head_lock(agent_id).await;
                binding = self.reload_option_binding(&binding)?;
                Some(guard)
            };
            binding = self
                .deliver_head_options_locked(binding, port, describe)
                .await?;
        }
        if !replay_first && awaiting {
            if saved_id.is_some() {
                return Err(first_send_pending());
            }
            // Head selection lives in plan.model, not in the legacy inline model.
            let object = request
                .as_object_mut()
                .ok_or_else(|| refuse("invalid_params", "A head send must be an object."))?;
            for member in crate::fetch_plan::admission::MEMBERS_REPLACED_BY_PLAN {
                object.remove(*member);
            }
            if binding.runner_module == crate::session_ref::BROCA_RUNNER {
                strip_ordered_delivery(object)?;
            }
            object.insert("plan".into(), binding.plan.clone());
        }
        // Every Broca head send names the class, as worker sends do. Broca
        // freezes a session's class at its first send that names one, so a
        // head whose creating send carried none still gets it, and a repeat
        // changes nothing.
        let session_class = crate::llm_runner_consumer::BrocaSessionClass::Head.as_str();
        if !replay_first
            && binding.runner_module == crate::session_ref::BROCA_RUNNER
            && crate::llm_runner_consumer::send_delivery::session_class_is_advertised(
                describe,
                session_class,
            )
        {
            if let Some(object) = request.as_object_mut() {
                object.insert("session_class".into(), json!(session_class));
            }
        }
        // An uncertain first send replays the saved request, not current settings.
        if !replay_first {
            if binding.runner_module == crate::session_ref::BROCA_RUNNER {
                crate::llm_runner_consumer::send_policy::apply_restart_for_purpose(
                    &mut request,
                    "head",
                );
            }
            project_head_cache(
                &binding.runner_module,
                &mut request,
                describe,
                binding.plan.get("model").unwrap_or(&binding.model),
                Path::new(&binding.project_root),
            )
            .await?;
            // Auth is a per-probe Broca send option, not a plan member. Thalamus
            // rejects it, and ordinary heads must keep their usual account routing.
            if let Some(object) = request.as_object_mut() {
                object.remove("auth");
                if binding.runner_module == crate::session_ref::BROCA_RUNNER {
                    if let Some(auth) = self
                        .store
                        .runner_head_auth(agent_id)
                        .map_err(|error| refuse("runner_head_store", error.to_string()))?
                    {
                        object.insert("auth".into(), auth);
                    }
                }
            }
            self.project_scenario_route(&binding, &mut request, !continuation)
                .await?;
            if request.get("keep_warm").is_some()
                && self
                    .store
                    .runner_head_is_probe(agent_id)
                    .map_err(|error| refuse("runner_head_store", error.to_string()))?
            {
                never_warm_probe_send(&mut request);
            }
        }
        if !replay_first && (awaiting || hire_note) {
            if awaiting {
                crate::message_marks::strip_creating_send(&mut request);
                project_first_send_retention(&self.store, &binding, &mut request, describe)?;
            }
            let mut record = request.clone();
            record["plan"] = binding.plan.clone();
            let prepared = PreparedFirstSend::new(&binding.plan_identity, &record)
                .map_err(|error| refuse("runner_head_store", error.to_string()))?;
            if !self
                .store
                .record_typed_runner_head_first_send(&binding, &prepared)
                .map_err(|error| match error.kind() {
                    prefrontal_core_store::CoreStoreErrorKind::Refused(
                        prefrontal_core_store::StoreRefusal::HireUnfinished,
                    ) => super::start_placement::hire_unfinished(),
                    _ => refuse("runner_head_store", error.to_string()),
                })?
            {
                return Err(refuse("runner_head_residence_changed", RESIDENCE_CHANGED));
            }
        }
        if replay_first && binding.harness != "broca" {
            // Thalamus already has its plan from adoption. The journal stores
            // it by content key, but it isn't part of a Thalamus send.
            request
                .as_object_mut()
                .expect("recorded send object")
                .remove("plan");
        }
        let mut sent = None;
        let inbox_attempt = inbox_attempt.as_ref();
        let mut reply = crate::message_marks::send_with_fallback(
            &format!("runner_head_send/{agent_id}"),
            request,
            crate::message_marks::refused_field,
            |first, retry| {
                if awaiting && crate::runner_head::plan_stale(&retry)
                    || retry.code == crate::llm_runner_consumer::SEND_OUTCOME_UNKNOWN
                    || catalog_send_error.is_some() && retry.code == "catalog_withdrawn"
                    || retry.code == prefrontal_core_store::fonso_admission::WAIT_CODE
                {
                    retry
                } else {
                    crate::message_marks::both_refused(first, retry)
                }
            },
            |request| {
                if awaiting {
                    sent = Some(request.clone());
                }
                self.call_catalog_inbox_send(
                    agent_id,
                    port,
                    inbox_attempt,
                    request,
                    catalog_send_error,
                    same_id_repeat,
                )
            },
        )
        .await;
        if awaiting
            && reply.as_ref().is_err_and(crate::runner_head::plan_stale)
            && (!replay_first
                || !option_delivery::plan_predates_cutover(&self.store, &binding.plan)?)
        {
            match port.recompose_plan(&binding, &binding.plan, false).await {
                Ok(Some(fresh)) if fresh.identity != binding.plan_identity => {
                    let mut replacement = binding.clone();
                    replacement.plan = fresh.value;
                    replacement.plan_identity = fresh.identity;
                    // The refusal didn't record the send id, so update the plan and send together.
                    let mut request = sent.clone().expect("a refused first send was dispatched");
                    request["plan"] = replacement.plan.clone();
                    crate::message_marks::strip_creating_send(&mut request);
                    let prepared = PreparedFirstSend::new(&replacement.plan_identity, &request)
                        .map_err(|error| refuse("runner_head_store", error.to_string()))?
                        .with_route_projection(fresh.head_route_projection)
                        .with_absences(fresh.left_out_providers);
                    if !self
                        .store
                        .replace_typed_runner_head_first_send(
                            &binding,
                            &prepared,
                            &fresh.app_server_state,
                            crate::clock::now_ms(),
                        )
                        .map_err(|error| refuse("runner_head_store", error.to_string()))?
                    {
                        return reply;
                    }
                    binding = replacement;
                    reply = self
                        .call_catalog_inbox_send(
                            agent_id,
                            port,
                            inbox_attempt,
                            request,
                            catalog_send_error,
                            same_id_repeat,
                        )
                        .await;
                }
                Ok(_) => {}
                Err(error) => reply = Err(error),
            }
        }
        if reply
            .as_ref()
            .is_err_and(|body| body.code == prefrontal_core_store::fonso_admission::WAIT_CODE)
        {
            // A local wait says nothing about an earlier dispatch and must
            // not erase its first-send journal.
            return reply;
        }
        if reply
            .as_ref()
            .is_err_and(|body| body.code == crate::llm_runner_consumer::SEND_OUTCOME_UNKNOWN)
        {
            if let Some(send_id) = send_id.as_deref().filter(|_| awaiting || hire_note) {
                self.store
                    .end_unknown_runner_head_first_send(&binding, send_id)
                    .map_err(|error| refuse("runner_head_store", error.to_string()))?;
            }
            return reply;
        }
        if let Some(send_id) = send_id.as_deref().filter(|_| awaiting) {
            if replay_first
                && reply.as_ref().is_err_and(|body| {
                    matches!(
                        body.code.as_str(),
                        "runner_head_not_sent"
                            | "runner_head_residence_changed"
                            | "runner_head_catalog_dispatch_deferred"
                    ) || crate::llm_runner_consumer::refusal_rule::daemon_route_refusal(
                        "", &body.code,
                    ) || crate::llm_runner_consumer::refusal_rule::repeat_refused_for_unnamed_model(
                        body,
                        sent.as_ref(),
                    )
                })
            {
                // Failure to dispatch the replay says nothing about the first call. Neither
                // does a runner that takes an exact repeat for a different message.
                return Err(refuse(
                    "runner_head_outcome_unknown",
                    first_send_pending().message,
                ));
            }
            if let Ok(send) = &reply {
                if crate::inbox::runner_head::unreceipted_failed_run(send) {
                    if let Some(run_id) = send["run_id"].as_str() {
                        if let Ok(status) = port
                            .call(
                                cortexkit_role_llm_runner::ops::RUN_STATUS,
                                json!({"run_id":run_id}),
                            )
                            .await
                        {
                            // A stopped catalog run does not say whether the
                            // send that started it wrote the message.
                            if catalog_send_error.is_none()
                                || status["error"]["provider_code"] != "catalog_withdrawn"
                            {
                                if let Some(refusal) =
                                    crate::inbox::runner_head::run_status_prewrite_refusal(&status)
                                {
                                    reply = Err(refusal);
                                }
                            }
                        }
                    }
                }
            }
            if hire_note
                && reply.as_ref().is_ok_and(|value| {
                    value["delivered"].is_null()
                        && (crate::llm_runner_consumer::RunnerSendWait::from_pending(value)
                            .is_some_and(|wait| wait.is_spending_wait())
                            || crate::llm_runner_consumer::SpendingWait::from_undelivered_send(
                                value,
                            )
                            .is_some())
                })
            {
                // The hire owns this receipt and will retry from the saved note.
                return reply;
            }
            match crate::inbox::runner_head::verdict(&reply) {
                crate::inbox::runner_head::Verdict::Landed => self
                    .store
                    .accept_typed_runner_head_first_send(&binding, send_id, crate::clock::now_ms()),
                crate::inbox::runner_head::Verdict::Refused(_) => self
                    .store
                    .clear_typed_runner_head_first_send(&binding, send_id)
                    .inspect(|cleared| {
                        if *cleared && binding.is_pending_broca_start() && reply.is_err() {
                            *refused_plan = Some(CreatingPlan {
                                identity: binding.plan_identity.clone(),
                                project_root: binding.project_root.clone(),
                            });
                        }
                    }),
                crate::inbox::runner_head::Verdict::Unknown(_) => Ok(false),
            }
            .map_err(|error| refuse("runner_head_store", error.to_string()))?;
        }
        if crate::runner_head_refresh::reply_reports_relaunch_failure(&reply) {
            let _recovery_guard = if !locked {
                Some(crate::runner_head_refresh::head_lock(agent_id).await)
            } else {
                None
            };
            crate::runner_head_refresh::recover_failed_relaunch(
                &self.store,
                &binding,
                port,
                crate::clock::now_ms(),
            )
            .await?;
        }
        reply
    }

    async fn call_catalog_inbox_send(
        &self,
        agent_id: &str,
        port: &dyn RunnerHeadPort,
        attempt: Option<&prefrontal_core_store::inbox::HeadSendAttempt>,
        request: Value,
        catalog_send_error: Option<&AtomicBool>,
        same_id_repeat: bool,
    ) -> Result<Value, ErrorBody> {
        if let Some(attempt) = attempt {
            use prefrontal_core_store::inbox::head_catalog::HeadCatalogKind;
            let send = request["send_id"].as_str().unwrap_or_default();
            let checked_stop = self
                .store
                .inbox_head_catalog_bound_hold(&attempt.attempt_id, send)
                .map_err(|error| refuse("runner_head_store", error.to_string()))?
                .filter(|row| row.kind == HeadCatalogKind::StoppedTurn);
            if !self
                .catalog_dispatch_current(
                    port,
                    &attempt.attempt_id,
                    checked_stop.as_ref(),
                    crate::clock::now_ms(),
                    same_id_repeat,
                )
                .await
                .map_err(|error| refuse("runner_head_store", error))?
            {
                if !same_id_repeat {
                    self.store
                        .inbox_head_catalog_defer_continuation(
                            &attempt.attempt_id,
                            crate::clock::now_ms(),
                        )
                        .map_err(|error| refuse("runner_head_store", error.to_string()))?;
                }
                return Err(refuse("runner_head_catalog_dispatch_deferred", ""));
            }
            if !self
                .store
                .inbox_pin_head_catalog_dispatch(
                    &attempt.attempt_id,
                    send,
                    &request,
                    same_id_repeat,
                    checked_stop.as_ref(),
                    crate::clock::now_ms(),
                )
                .map_err(|error| refuse("runner_head_store", error.to_string()))?
            {
                return Err(refuse("runner_head_catalog_dispatch_deferred", ""));
            }
        }
        self.admit_fonso_send(agent_id)?;
        let reply = port
            .call(crate::runner_head::OP_SESSION_SEND, request)
            .await;
        if let Some(flag) = catalog_send_error {
            flag.store(
                reply
                    .as_ref()
                    .is_err_and(|error| error.code == "catalog_withdrawn"),
                Ordering::Relaxed,
            );
        }
        reply
    }

    pub(super) fn admit_fonso_send(&self, agent: &str) -> Result<(), ErrorBody> {
        self.admit_fonso_unless(agent, |_| true)
    }

    pub(super) fn admit_fonso_start(&self, agent: &str) -> Result<(), ErrorBody> {
        use prefrontal_core_store::fonso_admission::FonsoWait;
        self.admit_fonso_unless(agent, |wait| wait == FonsoWait::ChatMissing)
    }

    fn admit_fonso_unless(
        &self,
        agent: &str,
        blocked: impl FnOnce(prefrontal_core_store::fonso_admission::FonsoWait) -> bool,
    ) -> Result<(), ErrorBody> {
        if let Some(wait) = self
            .store
            .fonso_wait(agent)
            .map_err(|error| refuse("runner_head_store", error.to_string()))?
            .filter(|wait| blocked(*wait))
        {
            let mut error = refuse(prefrontal_core_store::fonso_admission::WAIT_CODE, "");
            error.detail = Some(json!({"reason":wait.reason()}));
            return Err(error);
        }
        Ok(())
    }
}

pub(super) fn project_first_send_retention(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    binding: &RunnerHeadBinding,
    request: &mut Value,
    describe: &Value,
) -> Result<(), ErrorBody> {
    if store
        .is_fresh_probe_session(binding)
        .map_err(|_| crate::scenario::refuse("scenario_store"))?
    {
        crate::llm_runner_consumer::session_retention::apply_probe(request, describe);
    }
    Ok(())
}

impl SubcRunnerHeadPort {
    pub(super) async fn call_classified(
        &self,
        method: &str,
        params: Value,
    ) -> Result<Value, crate::runner_head::StartFailure> {
        let sender = crate::call_keepalive::work_sender();
        let mut pulse = crate::call_keepalive::Checkpoints::new(sender.as_deref());
        let stopped = |_| {
            ErrorBody::new(
                "turn_stopped",
                "The call to the agent's runner was cancelled.",
            )
        };
        let (handle, options) = pulse
            .supervise(self.open(method))
            .await
            .map_err(stopped)?
            .inspect_err(|error| {
                // `runner_head_residence_changed` refuses before any transport
                // (the head now lives elsewhere); only a failed route open
                // says the connection may be broken.
                if error.code != "runner_head_residence_changed" {
                    self.forget_connection();
                }
            })?;
        self.describe_plan(&params)
            .map_err(|error| ErrorBody::new("runner_head_not_sent", error.to_string()))?;
        let body = crate::message_marks::wire_body(method, params)
            .map_err(|error| ErrorBody::new("runner_head_not_sent", error.to_string()))?;
        let answer = if crate::call_keepalive::is_tool_work() {
            let consumer = self.consumer.clone();
            let (caller, mut dropped) = tokio::sync::watch::channel(());
            let task = tokio::spawn(async move {
                let (cancel, reply) = consumer.request_cancellable(&handle, body, options);
                tokio::pin!(reply);
                tokio::select! {
                    biased;
                    _ = dropped.changed() => {
                        let _ = cancel.cancel().await;
                        Err(CallError::OutcomeUnknown("The request to the agent's runner was cancelled after it was sent, so whether it took effect is unknown.".into()))
                    },
                    result = &mut reply => result,
                }
            });
            let result = pulse.supervise(task).await.map_err(stopped)?;
            drop(caller);
            match result {
                Ok(result) => result,
                Err(error) => Err(CallError::OutcomeUnknown(error.into())),
            }
        } else {
            self.consumer.request(&handle, body, options).await
        };
        let bytes = answer.map_err(|error| {
            // A runner's own refusal came back over a working connection.
            if !matches!(error, CallError::Module(_)) {
                self.forget_connection();
            }
            classify_start_call_error(method, error)
        })?;
        cortexkit_role_llm_runner::wire::read_reply::<Value>(&bytes).map_err(|error| {
            ErrorBody::new(
                "runner_head_reply_invalid",
                format!("{method} answered in an unexpected shape: {error}"),
            )
            .into()
        })
    }

    /// Stop the shared connection this port uses being handed to later calls.
    pub(super) fn forget_connection(&self) {
        if let Some((key, connection)) = &self.cached {
            self.manager.runner_head_ports.forget(key, connection);
        }
    }
}
