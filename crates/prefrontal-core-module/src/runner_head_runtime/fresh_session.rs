use super::*;
use prefrontal_core::manager::substrate::WorkerPlacement;
use prefrontal_core_store::runner_head::RunnerHeadBinding;

impl ManagerRuntime {
    pub async fn runner_head_fresh_session_using(
        &self,
        params: Value,
        backend: &dyn RunnerHeadStartBackend,
    ) -> Result<Value, ErrorBody> {
        use prefrontal_core_store::agent_registry::{ResidenceHarness, ResidenceState};
        #[derive(serde::Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Request {
            agent_id: String,
            expected_residence_epoch: i64,
            session: Option<String>,
        }
        let request: Request = serde_json::from_value(params).map_err(|_| {
            refuse(
                "invalid_params",
                "runner_head.fresh_session takes exactly agent_id and expected_residence_epoch.",
            )
        })?;
        self.refuse_reserved_runner_head(&request.agent_id)?;
        let _guard = crate::runner_head_refresh::head_lock(&request.agent_id).await;
        crate::op_error::ManagerOpError::require_current_computer(&self.store)
            .map_err(|error| refuse(error.code, error.message))?;
        self.refuse_reserved_runner_head(&request.agent_id)?;
        let probe = self
            .store
            .runner_head_is_probe(&request.agent_id)
            .map_err(|error| refuse("runner_head_store", error.to_string()))?;
        let agent = self
            .store
            .get_agent_row(&request.agent_id)
            .map_err(|error| refuse("runner_head_store", error.to_string()))?
            .filter(|agent| agent.terminal.is_none() && agent.role.is_fonso())
            .ok_or_else(|| {
                refuse(
                    "runner_head_unknown_agent",
                    "No live head has this agent id, so there is nothing to restart.",
                )
            })?;
        let source = agent
            .residence
            .as_ref()
            .filter(|residence| {
                (residence.harness == ResidenceHarness::Broca
                    || probe
                        && prefrontal_core_store::agent_registry::is_thalamus_runner_head_harness(
                            residence.harness.as_str(),
                        ))
                    && residence.state == ResidenceState::Live
            })
            .ok_or_else(|| {
                refuse(
                    "runner_head_unsupported_residence",
                    "Only a head that lives on Broca can restart on a fresh session this way.",
                )
            })?;
        if source.epoch != request.expected_residence_epoch {
            return Err(refuse(
                "runner_head_residence_changed",
                "The head's residence epoch is no longer the one given; read it again and retry.",
            ));
        }
        if !probe
            && !self
                .store
                .inbox_move_hold_active(&prefrontal_core_store::inbox::InboxTarget::Head(
                    request.agent_id.clone(),
                ))
                .map_err(|error| refuse("runner_head_store", error.to_string()))?
        {
            return Err(refuse(
                "runner_head_move_hold_required",
                "Put the head on core's move hold first, so nothing is delivered while its session changes.",
            ));
        }
        let mut address: Value = serde_json::from_str(&source.address_json).map_err(|_| {
            refuse(
                "runner_head_unsupported_residence",
                "The head's Broca residence names no session, so there is no old session to replace.",
            )
        })?;
        let previous_session = address["session"]
            .as_str()
            .filter(|session| !session.is_empty())
            .ok_or_else(|| {
                refuse(
                    "runner_head_unsupported_residence",
                    "The head's Broca residence names no session, so there is no old session to replace.",
                )
            })?
            .to_owned();
        let epoch = source.epoch.checked_add(1).ok_or_else(|| {
            refuse(
                "runner_head_residence_changed",
                "The head's residence epoch can't be raised any further.",
            )
        })?;
        if request.session.is_some() && !probe {
            return Err(refuse(
                "operator_required",
                "Only a scenario probe can adopt a session.",
            ));
        }
        let fresh_probe = probe && request.session.is_none();
        let old_binding = probe
            .then(|| self.scenario_probe(&request.agent_id))
            .transpose()?;
        if let (Some(binding), Some(session)) = (&old_binding, &request.session) {
            self.check_probe_release(binding, session)?;
        }
        let session = if probe {
            request
                .session
                .unwrap_or(format!("ses_{}", crate::scenario::nonce()?))
        } else {
            format!("alfonso:head:{}:{epoch}", request.agent_id)
        };
        if session == previous_session {
            return Err(refuse(
                "runner_head_start_conflict",
                "The fresh session name would equal the current one; nothing was changed.",
            ));
        }
        address["session"] = json!(session);
        let mut destination = source.clone();
        destination.epoch = epoch;
        destination.address_json = prefrontal_core::rfc8785::canonical_json(&address)
            .map_err(|error| refuse("runner_head_store", error.to_string()))?;
        let replaced = if probe {
            let binding = old_binding.as_ref().expect("probe binding was read");
            let release = if binding.native_session == previous_session
                && binding.harness == source.harness.as_str()
            {
                self.probe_release_supported(binding)
                    .await?
                    .then_some(binding)
            } else {
                None
            };
            self.store
                .switch_probe_session(
                    &request.agent_id,
                    Some(source),
                    &destination,
                    (&binding.runner_module, &session, fresh_probe),
                    release,
                    crate::clock::now_ms(),
                )
                .map_err(scenario_store)?
        } else {
            self.store.set_held_runner_head_residence(
                &request.agent_id,
                source,
                &destination,
                crate::clock::now_ms(),
            )
        };
        replaced.map_err(|_| {
                refuse(
                    "runner_head_residence_changed",
                    "The head's residence or move hold changed while the fresh session was being reserved; nothing was changed. Check both and retry.",
                )
            })?;
        // Cancel old-session observers immediately. Broca creates the replacement
        // only when it accepts the first message carrying core's saved plan.
        let bindings = self
            .store
            .live_runner_head_subscription_bindings()
            .map_err(|error| refuse("runner_head_store", error.to_string()))?;
        self.retain_runner_head_subscriptions(&bindings);
        backend.sync_binding().await?;
        Ok(
            json!({"agent_id": request.agent_id, "previous_session": previous_session,
            "session": session, "residence_epoch": epoch, "awaiting_start": true}),
        )
    }

    pub(super) fn retain_runner_head_subscriptions(
        &self,
        bindings: &[prefrontal_core_store::runner_head::RunnerHeadSubscriptionBinding],
    ) {
        let hub = self.subscription_hub();
        let keys = bindings.iter().map(subscription_key_for).collect();
        hub.retain_runner_head_subscriptions(&keys);
        hub.retain_runner_head_read_access(bindings.iter().map(|binding| {
            [
                binding.agent_id.as_str(),
                binding.runner_module.as_str(),
                binding.harness.as_str(),
                binding.native_session.as_str(),
                binding.project_root.as_str(),
            ]
        }));
    }

    pub(crate) fn check_probe_release(
        &self,
        binding: &RunnerHeadBinding,
        session: &str,
    ) -> Result<(), ErrorBody> {
        if self
            .store
            .probe_release_recorded(&binding.runner_module, &binding.harness, session)
            .map_err(scenario_store)?
        {
            return Err(refuse("scenario_session_released", "This probe session was replaced by a reset and is being released on its runner, so it can't be adopted again. Reset the probe to start a fresh session."));
        }
        Ok(())
    }

    async fn probe_release_supported(
        &self,
        binding: &RunnerHeadBinding,
    ) -> Result<bool, ErrorBody> {
        if !self
            .store
            .is_fresh_probe_session(binding)
            .map_err(scenario_store)?
        {
            return Ok(false);
        }
        let placement = WorkerPlacement::new(&binding.runner_module, Some(&binding.harness));
        let Ok(consumer) = self
            .work
            .llm_runner_consumer_for_placement(&placement)
            .await
        else {
            return Ok(false);
        };
        Ok(consumer.session_retention_declared().await == Some(true))
    }
}

fn scenario_store(_: prefrontal_core_store::CoreStoreError) -> ErrorBody {
    crate::scenario::refuse("scenario_store")
}
