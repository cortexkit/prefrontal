use prefrontal_core_store::{ConsultPause, ConsultPauseAttempt};

fn pause_error(code: &'static str, message: &'static str) -> ManagerOpError {
    ManagerOpError {
        code,
        message: message.into(),
    }
}

/// The call that resumes `consult`: spec campaigns resume through `work`, Athena
/// consults through `athena`.
fn resume_call(consult: &ConsultRecord) -> String {
    if consult.kind == ConsultKind::Spec {
        format!("work(action=\"resume\", id=\"{}\")", consult.consult_id)
    } else {
        format!(
            "athena(action=\"resume\", consult_id=\"{}\")",
            consult.consult_id
        )
    }
}

impl CampaignService {
    pub fn pause_defers_spec_result(
        &self,
        ports: &dyn CampaignPorts,
        attempt: &LlmAttemptRecord,
    ) -> bool {
        ports
            .store()
            .get_consult(&attempt.consult_id)
            .ok()
            .flatten()
            .is_some_and(|consult| {
                consult.kind == ConsultKind::Spec
                    && ((attempt.phase == ConsultPhase::Merge
                        && attempt.subject_key != SPEC_RULING_APPLICATION_SUBJECT)
                        || (attempt.phase == ConsultPhase::Synthesize
                            && attempt.subject_key == SPEC_SLICE_PLAN_REASK_SUBJECT))
            })
    }

    pub async fn deferred_spec_result(
        &self,
        ports: &dyn CampaignPorts,
        attempt: &LlmAttemptRecord,
        held: &ConsultPauseAttempt,
    ) -> Result<Option<prefrontal_base::llm_runner_consumer::LlmRunnerRunResult>, ManagerOpError>
    {
        let run = held.stop_run_id.as_deref().ok_or_else(|| {
            pause_error(
                "pause_result_unconfirmed",
                "A seat finished during the pause, but core has no record of which run finished it, so the consult stays paused. Try resume again; if this repeats, cancel the consult.",
            )
        })?;
        let cached = attempt
            .registry_context_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            .and_then(|context| {
                serde_json::from_value::<prefrontal_base::llm_runner_consumer::LlmRunnerRunResult>(
                    context["pauseResume"]["completedRunResult"].clone(),
                )
                .ok()
            })
            .filter(|result| result.run_id == run);
        if let Some(result) = cached {
            return Ok(Some(result));
        }
        let consult = ports
            .store()
            .get_consult(&attempt.consult_id)
            .map_err(ManagerOpError::store)?
            .ok_or_else(|| pause_error("not_found", "No consult has this id."))?;
        let root = consult_attempt_session_bind(attempt, &consult.caller_directory);
        let scope = super::repository_session::stored_selector(ports.store(), &attempt.session_id)
            .map_err(|error| ManagerOpError::executor(error.to_string()))?;
        match self.work.llm_runner_consumer_for_placement(&Self::consult_worker_placement(attempt)).await?.run_result_in(&root,&attempt.session_id,run,scope.as_ref()).await {
            Ok(result) => Ok(Some(result)),
            Err(prefrontal_base::llm_runner_consumer::LlmRunnerConsumerError::Module {code,..})
                if matches!(code.as_str(),"not_found"|"unknown_run") => Ok(None),
            Err(_) => Err(pause_error("pause_result_unconfirmed","A seat finished during the pause, but Broca didn't answer when core asked for its result, so the consult stays paused. Try resume again.")),
        }
    }

    pub fn consult_is_paused(&self, ports: &dyn CampaignPorts, id: &str) -> bool {
        // Unknown pause state must not admit work.
        ports.store().is_consult_paused(id).unwrap_or(true)
    }

    pub fn task_campaign(
        &self,
        ports: &dyn CampaignPorts,
        id: &str,
    ) -> Result<Option<String>, ManagerOpError> {
        let Some(item) = ports
            .store()
            .work_item_for_execution(id)
            .map_err(ManagerOpError::store)?
        else {
            return Ok(None);
        };
        Ok(ports
            .store()
            .work_item_campaign(&item)
            .map_err(ManagerOpError::store)?
            .map(|(id, _, _)| id))
    }

    pub fn pause_consult_target(
        &self,
        ports: &dyn CampaignPorts,
        params: &Value,
    ) -> Result<ConsultRecord, ManagerOpError> {
        let id = req_str(params, "consultId")?;
        let consult = ports
            .store()
            .get_consult(&id)
            .map_err(ManagerOpError::store)?
            .ok_or_else(|| pause_error("not_found", "No consult has this id."))?;
        if params["campaignOnly"] == true && consult.kind != ConsultKind::Spec {
            return Err(pause_error("pause_unsupported_kind", "work pause and resume act on spec campaigns. To pause or resume an Athena consult, use athena with action set to pause or resume."));
        }
        if consult.phase.is_terminal() {
            return Err(pause_error(
                "pause_consult_not_live",
                "This consult has already finished, so there is nothing to pause or resume.",
            ));
        }
        Ok(consult)
    }

    pub async fn pause_consult_op(
        &self,
        ports: Arc<dyn CampaignPorts>,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        let reply = self
            .pause_consult_from(ports.clone(), params, None, &mut PausePass::default())
            .await?;
        if reply["stopOutcomeUnknown"] == true {
            self.defer_consult_pause(ports.as_ref());
        }
        Ok(reply)
    }

    async fn pause_consult_from(
        &self,
        ports: Arc<dyn CampaignPorts>,
        params: Value,
        parent: Option<&str>,
        pass: &mut PausePass,
    ) -> Result<Value, ManagerOpError> {
        let consult = self.pause_consult_target(ports.as_ref(), &params)?;
        let Some(_guard) = self.consult.claim_drive(&consult.consult_id) else {
            return Err(pause_error(
                "busy",
                "Another operation on this consult is running. Try the pause again in a moment.",
            ));
        };
        let Some(_launch_guard) = ports
            .checkout_slots()
            .claim(&consult.consult_id, "consult pause")
        else {
            return Err(pause_error(
                "busy",
                "A slice of this campaign is starting right now. Try the pause again in a moment.",
            ));
        };
        let reason = opt_str(&params, "reason").unwrap_or_else(|| "Paused by its owner".into());
        let paused_by = opt_str(&params, "callerSessionID")
            .or_else(|| opt_str(&params, "callerSession"))
            .or_else(|| consult.caller_session.clone())
            .unwrap_or_else(|| "unknown".into());
        let read_pause = || {
            ports
                .store()
                .consult_pause(&consult.consult_id)
                .map_err(ManagerOpError::store)
        };
        let mut pause = read_pause()?;
        // A child can be released while its parent is stopping another child.
        // Recheck the release under the child's drive claim before adding a hold.
        if parent.is_some_and(|parent| {
            pause.as_ref().is_some_and(|held| {
                held.parent_pause_id.as_deref() == Some(parent) && held.resumed_at.is_some()
            })
        }) {
            return Ok(json!({"paused":true,"stopOutcomeUnknown":false}));
        }
        pause = pause.filter(|held| held.resumed_at.is_none());
        let created = if pause.is_none() {
            let created = ports
                .store()
                .record_consult_pause_with_parent(
                    &consult.consult_id,
                    &format!("pause-{}", mint_uuid_like()),
                    &paused_by,
                    &reason,
                    now_ms(),
                    parent,
                )
                .map_err(ManagerOpError::store)?;
            pause = read_pause()?.filter(|held| held.resumed_at.is_none());
            created
        } else {
            false
        };
        let mut pause = pause.ok_or_else(|| {
            pause_error(
                "pause_consult_not_live",
                "The consult finished before its pause was recorded, so nothing is paused.",
            )
        })?;
        let taking_ownership = parent.is_none() && pause.parent_pause_id.is_some();
        if taking_ownership {
            ports
                .store()
                .own_inherited_consult_pause(&pause.pause_id, &paused_by, &reason)
                .map_err(ManagerOpError::store)?;
            pause.paused_by = paused_by;
            pause.reason = reason;
            pause.parent_pause_id = None;
        }
        if created || taking_ownership {
            ports.rearm_recovery(RecoveryRearmSite::ConsultKickDrive);
        }
        if consult.kind == ConsultKind::Spec {
            // A paused campaign launches nothing; resume re-arms its re-probes.
            self.spec
                .clear_spec_dispatch_reprobes_for_campaign(&consult.consult_id);
        }
        let confirmed = self
            .stop_paused_consult(ports.clone(), &consult, &pause, pass)
            .await;
        if !ports
            .store()
            .is_consult_paused(&consult.consult_id)
            .map_err(ManagerOpError::store)?
        {
            return Err(pause_error(
                "pause_consult_not_live",
                "The consult finished while it was being paused, so nothing is paused.",
            ));
        }
        let text = if confirmed {
            format!(
                "Paused {}. Its running work stopped at a safe point, and finished work is kept. Resume it with {}.",
                consult.consult_id,
                resume_call(&consult)
            )
        } else {
            format!(
                "Paused {}, but not all of its running work has confirmed the stop yet; core keeps retrying. Resume it with {}.",
                consult.consult_id,
                resume_call(&consult)
            )
        };
        Ok(
            json!({"ok":true,"consultId":consult.consult_id,"paused":true,"pause":pause,
            "stopOutcomeUnknown":!confirmed,"rendered_text":text}),
        )
    }

    pub async fn pause_attempt_status(
        &self,
        ports: &dyn CampaignPorts,
        root: &Path,
        consumer: Option<&LlmRunnerConsumer>,
        attempt: &LlmAttemptRecord,
    ) -> Result<Option<LlmRunnerStatusSnapshot>, ManagerOpError> {
        let script = self.consult_probe_script.lock().unwrap().clone();
        if let Some(script) = script.as_ref() {
            return Ok(Some(script.status.clone()));
        }
        let consumer = consumer.ok_or_else(|| {
            pause_error(
                "executor",
                "Broca can't be reached, so core can't stop this seat yet. The consult stays paused, and core retries the stop.",
            )
        })?;
        let stop = super::send_stop::ConsultSendStop {
            consumer,
            store: ports.store().as_ref(),
            root,
            attempt,
            read_as: "consult_pause",
        };
        use prefrontal_base::llm_runner_consumer::SendStopTarget;
        let run = match stop.stop_queue().await.map_err(|error| ManagerOpError {
            code: "pause_stop_unconfirmed",
            message: error.to_string(),
        })? {
            SendStopTarget::Started(run) | SendStopTarget::Finished(run) => run,
            SendStopTarget::DeliveredWithoutRun | SendStopTarget::Settled => return Ok(None),
            SendStopTarget::Pending(_) => unreachable!("stop_queue does not return pending"),
        };
        prefrontal_base::bus::broca_run_events::read_as(
            "consult_pause",
            self.consult_attempt_run_status(
                ports,
                root,
                Some(consumer),
                None,
                &attempt.session_id,
                Some(&run),
            ),
        )
        .await
        .map(Some)
        .map_err(|error| ManagerOpError::executor(error.to_string()))
    }

    pub async fn stop_paused_attempt(
        &self,
        ports: Arc<dyn CampaignPorts>,
        consult: &ConsultRecord,
        pause: &ConsultPause,
        held: &ConsultPauseAttempt,
    ) -> Result<(), ManagerOpError> {
        let Some(attempt) = ports
            .store()
            .get_llm_attempt(&held.attempt_id)
            .map_err(ManagerOpError::store)?
        else {
            return Ok(());
        };
        if matches!(
            attempt.state,
            LlmAttemptState::Replied
                | LlmAttemptState::Failed
                | LlmAttemptState::Dead
                | LlmAttemptState::Canceled
                | LlmAttemptState::Superseded
        ) {
            return ports
                .store()
                .record_consult_pause_stop(&pause.pause_id, &attempt.attempt_id, None, "completed")
                .map_err(ManagerOpError::store);
        }
        if held.stop_state != "stopping" {
            return Ok(());
        }
        if crate::consult::runtime::catalog_hold::seat_is_parked(&attempt) {
            // Nothing of this seat runs, and its hold already keeps what it sends next.
            return ports
                .store()
                .record_consult_pause_stop(&pause.pause_id, &attempt.attempt_id, None, "held")
                .map_err(ManagerOpError::store);
        }
        let root = consult_attempt_session_bind(&attempt, &consult.caller_directory);
        let scripted = self.consult_probe_script.lock().unwrap().is_some();
        let consumer = if scripted {
            None
        } else {
            Some(
                self.work
                    .llm_runner_consumer_for_session(&attempt.session_id)
                    .await?,
            )
        };
        let status = self
            .pause_attempt_status(ports.as_ref(), &root, consumer.as_deref(), &attempt)
            .await?;
        let Some(status) = status else {
            return ports
                .store()
                .record_consult_pause_stop(&pause.pause_id, &attempt.attempt_id, None, "retracted")
                .map_err(ManagerOpError::store);
        };
        if matches!(
            status.state,
            Some(LlmRunnerLineageRunState::Completed | LlmRunnerLineageRunState::MaxSteps)
        ) {
            if self.pause_defers_spec_result(ports.as_ref(), &attempt) {
                return ports
                    .store()
                    .record_consult_pause_stop(
                        &pause.pause_id,
                        &attempt.attempt_id,
                        status.run_id.as_deref(),
                        "completed",
                    )
                    .map_err(ManagerOpError::store);
            }
            self.harvest_terminal_consult_attempt_with_status(
                ports.clone(),
                &attempt,
                &root,
                consumer.as_deref(),
                Some(status.clone()),
                now_ms(),
            )
            .await;
            if ports
                .store()
                .get_llm_attempt(&attempt.attempt_id)
                .map_err(ManagerOpError::store)?
                .is_some_and(|row| row.state == LlmAttemptState::Replied)
            {
                return ports
                    .store()
                    .record_consult_pause_stop(
                        &pause.pause_id,
                        &attempt.attempt_id,
                        status.run_id.as_deref(),
                        "completed",
                    )
                    .map_err(ManagerOpError::store);
            }
        }
        let run = held
            .stop_run_id
            .as_deref()
            .or(status.run_id.as_deref())
            .ok_or_else(|| {
                pause_error(
                    "pause_stop_unconfirmed",
                    "Core can't tell yet which run this seat is on. The consult stays paused, and core retries the stop.",
                )
            })?;
        ports
            .store()
            .record_consult_pause_stop(&pause.pause_id, &attempt.attempt_id, Some(run), "stopping")
            .map_err(ManagerOpError::store)?;
        {
            let outcome = self
                .work
                .request_pause_safe_stop(&root, &attempt.session_id, run, false)
                .await?;
            if outcome.is_miss() {
                return Err(pause_error(
                    "pause_stop_unconfirmed",
                    "Broca didn't confirm that this seat stopped. The consult stays paused, and core retries the stop.",
                ));
            }
            if matches!(
                outcome,
                LlmRunnerCancelOutcome::AlreadyEnded {
                    state: Some(
                        LlmRunnerLineageRunState::Completed | LlmRunnerLineageRunState::MaxSteps
                    )
                }
            ) {
                if self.pause_defers_spec_result(ports.as_ref(), &attempt) {
                    return ports
                        .store()
                        .record_consult_pause_stop(
                            &pause.pause_id,
                            &attempt.attempt_id,
                            Some(run),
                            "completed",
                        )
                        .map_err(ManagerOpError::store);
                }
                self.harvest_terminal_consult_attempt(
                    ports.clone(),
                    &attempt,
                    &root,
                    consumer.as_deref(),
                    now_ms(),
                )
                .await;
            }
        }
        let state = if ports
            .store()
            .get_llm_attempt(&attempt.attempt_id)
            .map_err(ManagerOpError::store)?
            .is_some_and(|row| row.state == LlmAttemptState::Replied)
        {
            "completed"
        } else {
            "stopped"
        };
        ports
            .store()
            .record_consult_pause_stop(&pause.pause_id, &attempt.attempt_id, Some(run), state)
            .map_err(ManagerOpError::store)
    }

    pub fn campaign_pause_reason(pause: &ConsultPause) -> String {
        format!("Paused with its campaign ({})", pause.pause_id)
    }

    async fn stop_paused_consult(
        &self,
        ports: Arc<dyn CampaignPorts>,
        consult: &ConsultRecord,
        pause: &ConsultPause,
        pass: &mut PausePass,
    ) -> bool {
        if let Some(confirmed) = pass.stops.get(&pause.pause_id) {
            return *confirmed;
        }
        let confirmed = self.check_pause_stops(ports, consult, pause, pass).await;
        pass.stops.insert(pause.pause_id.clone(), confirmed);
        confirmed
    }

    async fn check_pause_stops(
        &self,
        ports: Arc<dyn CampaignPorts>,
        consult: &ConsultRecord,
        pause: &ConsultPause,
        pass: &mut PausePass,
    ) -> bool {
        let Ok(attempts) = ports
            .store()
            .stopping_consult_pause_attempts(&pause.pause_id)
        else {
            return false;
        };
        let mut confirmed = true;
        for attempt in attempts {
            if self
                .stop_paused_attempt(ports.clone(), consult, pause, &attempt)
                .await
                .is_err()
            {
                confirmed = false;
            }
        }
        if consult.role == ConsultRole::PartitionParent {
            let Ok(children) = ports.store().partition_pause_children(pause, false) else {
                return false;
            };
            for child in children {
                let stopped = match child.open_pause_id.as_ref().and_then(|id| pass.stops.get(id)) {
                    Some(stopped) => *stopped,
                    None => Box::pin(self.pause_consult_from(ports.clone(), json!({"consultId":child.consult_id,
                        "callerSessionID":child.caller_session,"reason":"Paused with its parent consult"}),Some(&pause.pause_id),pass)).await
                        .is_ok_and(|reply| reply["paused"] == true && reply["stopOutcomeUnknown"] != true),
                };
                if let Some(id) = child.open_pause_id {
                    pass.stops.entry(id).or_insert(stopped);
                }
                confirmed &= stopped;
            }
        }
        if consult.kind == ConsultKind::Spec {
            let Ok(workers) = ports.store().consult_campaign_workers(&consult.consult_id) else {
                return false;
            };
            for id in workers {
                let Ok(Some(reading)) = self.work.worker_reads.by_id(ports.store(), &id) else {
                    continue;
                };
                let task = &reading.task;
                if task.finalized_at.is_some()
                    || !matches!(
                        task.task_state.as_deref().unwrap_or(&task.status_snapshot),
                        "running"
                    )
                {
                    continue;
                }
                // Core ends an automatic hold by itself once a model account is free, so
                // only taking it over keeps the worker stopped with its campaign.
                let Ok(hold) = ports.store().task_hold(&id) else {
                    confirmed = false;
                    continue;
                };
                let automatic = matches!(
                    hold,
                    Some(prefrontal_core_store::TaskHold::Automatic { .. })
                );
                // An active worker pause with a different reason is independent
                // of this campaign's pause and must not be replaced.
                if !automatic
                    && ports
                        .store()
                        .get_task_pause(&id)
                        .ok()
                        .flatten()
                        .is_some_and(|held| {
                            (held.resumed_at.is_none()
                                && held.reason != Self::campaign_pause_reason(pause))
                                || (held.resumed_at.is_some()
                                    && held.reason == Self::campaign_pause_reason(pause))
                        })
                {
                    continue;
                }
                if !automatic
                    && self.work.owner_pause_stop_confirmed(&task)
                    && ports.store().is_task_paused(&id).unwrap_or(false)
                {
                    continue;
                }
                match self.work.pause_campaign_worker(ports.work_context(), json!({"backgroundTaskId":id,"callerSessionID":consult.caller_session,"reason":Self::campaign_pause_reason(pause)}), &consult.consult_id).await {
                    Ok(reply) if reply["paused"] == true && reply["stopOutcomeUnknown"] != true => {},
                    _ => confirmed = false,
                }
            }
        }
        confirmed
    }

    pub async fn resume_consult_op(
        &self,
        ports: Arc<dyn CampaignPorts>,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        ManagerOpError::require_current_computer(ports.store())?;
        let result = self
            .resume_consult_in_pass(
                ports.clone(),
                params.clone(),
                None,
                &mut PausePass::default(),
            )
            .await;
        if Self::pause_resume_pending(ports.as_ref(), &params, &result) {
            self.defer_consult_pause(ports.as_ref());
        }
        result
    }

    async fn resume_consult_in_pass(
        &self,
        ports: Arc<dyn CampaignPorts>,
        params: Value,
        expected_parent: Option<&str>,
        pass: &mut PausePass,
    ) -> Result<Value, ManagerOpError> {
        let consult = self.pause_consult_target(ports.as_ref(), &params)?;
        let Some(_guard) = self.consult.claim_drive(&consult.consult_id) else {
            return Err(pause_error(
                "busy",
                "Another operation on this consult is running. Try the resume again in a moment.",
            ));
        };
        let pause = ports
            .store()
            .consult_pause(&consult.consult_id)
            .map_err(ManagerOpError::store)?
            .ok_or_else(|| pause_error("consult_not_paused", "This consult isn't paused."))?;
        if pause.resumed_at.is_some() {
            return Ok(
                json!({"ok":true,"paused":false,"rendered_text":format!("{} was already resumed.", consult.consult_id)}),
            );
        }
        if expected_parent.is_some_and(|parent| pause.parent_pause_id.as_deref() != Some(parent)) {
            return Ok(json!({"paused":false}));
        }
        if let Some(parent) = pause.parent_pause_id.as_deref() {
            if ports
                .store()
                .open_consult_pauses()
                .map_err(ManagerOpError::store)?
                .iter()
                .any(|held| held.pause_id == parent && held.resume_requested_at.is_none())
            {
                return Err(pause_error(
                    "parent_consult_paused",
                    "This consult was paused together with its parent consult. Resume the parent instead, and this one resumes with it.",
                ));
            }
        }
        ports
            .store()
            .request_consult_resume(&pause.pause_id, now_ms())
            .map_err(ManagerOpError::store)?;
        if !self
            .stop_paused_consult(ports.clone(), &consult, &pause, pass)
            .await
        {
            return Err(pause_error(
                "pause_stop_unconfirmed",
                "Not all of this consult's running work has confirmed its stop yet, so it stays paused. Core keeps retrying; try resume again shortly.",
            ));
        }
        let mut children_pending = false;
        if consult.role == ConsultRole::PartitionParent {
            for child in ports
                .store()
                .partition_pause_children(&pause, true)
                .map_err(ManagerOpError::store)?
            {
                if let Some(id) = child.open_pause_id {
                    pass.resumes.insert(id);
                }
                let result = Box::pin(self.resume_consult_in_pass(
                    ports.clone(),
                    json!({"consultId":child.consult_id,"callerSessionID":child.caller_session}),
                    Some(&pause.pause_id),
                    pass,
                ))
                .await?;
                children_pending |= result["paused"] == true;
            }
        }
        let mut workers_pending = false;
        if consult.kind == ConsultKind::Spec {
            for held in ports
                .store()
                .paused_tasks_for_parent(consult.caller_session.as_deref().unwrap_or_default())
                .map_err(ManagerOpError::store)?
            {
                if held.reason != Self::campaign_pause_reason(&pause) {
                    continue;
                }
                self.work.resume_worker_op(ports.clone().owned_work_context(), json!({"backgroundTaskId":held.background_task_id,"callerSessionID":consult.caller_session})).await?;
                workers_pending |= ports
                    .store()
                    .is_task_paused(&held.background_task_id)
                    .map_err(ManagerOpError::store)?;
            }
        }
        if workers_pending || children_pending {
            return Ok(
                json!({"ok":true,"paused":true,"resuming":true,"rendered_text":format!("Resuming {}: its child consults or campaign workers resume first, and it continues by itself once they have.", consult.consult_id)}),
            );
        }
        let now = now_ms();
        let mut markers = Vec::new();
        for held in ports
            .store()
            .consult_pause_attempts(&pause.pause_id)
            .map_err(ManagerOpError::store)?
        {
            if !matches!(
                held.stop_state.as_str(),
                "stopped" | "retracted" | "completed"
            ) {
                continue;
            }
            let Some(attempt) = ports
                .store()
                .get_llm_attempt(&held.attempt_id)
                .map_err(ManagerOpError::store)?
            else {
                continue;
            };
            if !matches!(
                attempt.state,
                LlmAttemptState::Prepared | LlmAttemptState::Sent | LlmAttemptState::Canceling
            ) {
                continue;
            }
            let replay_expired = if held.stop_state == "completed" {
                if !self.pause_defers_spec_result(ports.as_ref(), &attempt) {
                    continue;
                }
                if let Some(result) = self
                    .deferred_spec_result(ports.as_ref(), &attempt, &held)
                    .await?
                {
                    let context: Value = attempt
                        .registry_context_json
                        .as_deref()
                        .and_then(|raw| serde_json::from_str(raw).ok())
                        .unwrap_or_else(|| json!({}));
                    let mut marker = context
                        .get("pauseResume")
                        .filter(|marker| marker.is_object())
                        .cloned()
                        .unwrap_or_else(|| json!({}));
                    marker["completedRunResult"] = serde_json::to_value(result)
                        .map_err(|error| ManagerOpError::executor(error.to_string()))?;
                    markers.push((attempt.attempt_id.clone(), marker.to_string()));
                    continue;
                }
                true
            } else {
                false
            };
            let send_id = format!("{}-pause-{}", attempt.send_id, pause.pause_id);
            let request = if held.stop_state == "retracted" {
                let recorded: prefrontal_base::llm_runner_consumer::RecordedSend =
                    if let Some((_, marker)) = consult_active_turn_marker(&attempt) {
                        serde_json::from_value(marker["request"].clone())
                    } else {
                        let raw = ports
                            .store()
                            .pending_attempt_broca_request(&attempt.session_id, &attempt.send_id)
                            .map_err(ManagerOpError::store)?;
                        serde_json::from_str(raw.as_deref().unwrap_or("null"))
                    }
                    .map_err(|error| ManagerOpError::executor(error.to_string()))?;
                let mut request = std::sync::Arc::unwrap_or_clone(recorded.request);
                request["send_id"] = json!(send_id);
                for key in ["dedupe_key", "expires_at_ms"] {
                    request.as_object_mut().unwrap().remove(key);
                }
                request
            } else {
                let frozen = if replay_expired {
                    consult_active_turn_marker(&attempt)
                        .and_then(|(_, marker)| marker["request"]["request"].as_object().cloned())
                        .map(Value::Object)
                        .unwrap_or(
                            serde_json::from_str(&attempt.send_payload_json)
                                .map_err(|error| ManagerOpError::invalid(error.to_string()))?,
                        )
                } else {
                    serde_json::from_str(&attempt.send_payload_json)
                        .map_err(|error| ManagerOpError::invalid(error.to_string()))?
                };
                let mut payload: Value = frozen;
                for key in [
                    "send_id",
                    "dedupe_key",
                    "expires_at_ms",
                    "system",
                    "tools",
                    "prompt_blocks",
                    "tool_plan",
                    "plan",
                    prefrontal_base::structured_output::FROZEN_CONTRACT_KEY,
                ] {
                    payload.as_object_mut().unwrap().remove(key);
                }
                if !replay_expired {
                    payload["prompt"] = json!("Your work was paused and has now resumed. Continue from where you stopped, in this same session, and submit your result as before.");
                }
                prefrontal_base::llm_runner_consumer::inherited_send_request(
                    &attempt.session_id,
                    &send_id,
                    payload,
                )
                .map_err(|error| ManagerOpError::executor(error.to_string()))?
            };
            let root = consult_attempt_session_bind(&attempt, &consult.caller_directory);
            let scripted = self.consult_probe_script.lock().unwrap().is_some();
            let scope = if scripted {
                None
            } else {
                self.consult_attempt_scope_ready(ports.as_ref(), &root, &attempt)
                    .await
                    .map_err(|error| ManagerOpError::executor(error.to_string()))?
            };
            let request = if scripted || held.stop_state == "retracted" {
                request
            } else {
                self.work
                    .llm_runner_consumer_for_session(&attempt.session_id)
                    .await?
                    .prepare_raw_send_in(&root, &attempt.session_id, scope.as_ref(), request)
                    .await
                    .map_err(|error| ManagerOpError::executor(error.to_string()))?
            };
            let recorded = prefrontal_base::llm_runner_consumer::RecordedSend {
                send_id: send_id.clone(),
                request: request.into(),
                project_root: Some(root),
                scope: scope
                    .as_ref()
                    .map(prefrontal_base::llm_runner_consumer::RecordedScope::capture),
            };
            let sequence = consult_active_turn_marker(&attempt)
                .map(|(_, marker)| marker["continuationSeq"].as_u64().unwrap_or(0) + 1)
                .unwrap_or(1);
            markers.push((attempt.attempt_id.clone(),json!({"attemptId":attempt.attempt_id,"sendId":send_id,"claimedAt":now,"continuationSeq":sequence,"replayedExpiredResult":replay_expired,"request":recorded}).to_string()));
        }
        let resumed = ports
            .store()
            .complete_consult_resume(&pause.pause_id, &markers, now)
            .map_err(ManagerOpError::store)?;
        drop(_guard);
        if resumed {
            if consult.kind == ConsultKind::Spec {
                self.rearm_spec_dispatch_reprobes_for_campaign(
                    ports.as_ref(),
                    &consult.consult_id,
                    now_ms(),
                );
            }
            self.kick_consult(ports.as_ref(), consult.consult_id.clone());
            ports.rearm_recovery(RecoveryRearmSite::ConsultKickDrive);
        }
        let text = if resumed {
            format!(
                "Resumed {}. Its stopped work continues where it left off.",
                consult.consult_id
            )
        } else {
            format!(
                "The resume of {} is recorded but not finished yet; core completes it by itself.",
                consult.consult_id
            )
        };
        Ok(json!({"ok":true,"consultId":consult.consult_id,"paused":!resumed,"rendered_text":text}))
    }

    fn defer_consult_pause(&self, ports: &dyn CampaignPorts) {
        self.consult.defer_recovery(
            "consult-pause".into(),
            ports.recovery_clock().now_ms().saturating_add(30_000),
        );
    }

    fn pause_resume_pending(
        ports: &dyn CampaignPorts,
        params: &Value,
        result: &Result<Value, ManagerOpError>,
    ) -> bool {
        match result {
            Ok(reply) => reply["paused"] == true,
            Err(error) if error.code == "parent_consult_paused" => false,
            Err(_) => opt_str(params, "consultId").is_some_and(|id| {
                ports
                    .store()
                    .consult_pause(&id)
                    .ok()
                    .flatten()
                    .is_some_and(|held| {
                        held.resume_requested_at.is_some() && held.resumed_at.is_none()
                    })
            }),
        }
    }

    pub async fn run_consult_pause_recovery(&self, ports: Arc<dyn CampaignPorts>) {
        let Ok(pauses) = ports.store().consult_pause_recovery_candidates() else {
            self.defer_consult_pause(ports.as_ref());
            return;
        };
        let mut pass = PausePass::default();
        let mut pending = false;
        for pause in pauses {
            if pause.resume_requested_at.is_some() {
                if pass.resumes.contains(&pause.pause_id) {
                    continue;
                }
            } else if let Some(confirmed) = pass.stops.get(&pause.pause_id) {
                pending |= !confirmed;
                continue;
            }
            let consult = match ports.store().get_consult(&pause.consult_id) {
                Ok(Some(consult)) if !consult.phase.is_terminal() => consult,
                Ok(_) => continue,
                Err(_) => {
                    pending = true;
                    continue;
                }
            };
            if pause.resume_requested_at.is_some() {
                let params =
                    json!({"consultId":pause.consult_id,"callerSessionID":consult.caller_session});
                let result = self
                    .resume_consult_in_pass(ports.clone(), params.clone(), None, &mut pass)
                    .await;
                pending |= Self::pause_resume_pending(ports.as_ref(), &params, &result);
            } else if let Some(_guard) = self.consult.claim_drive(&pause.consult_id) {
                pending |= !self
                    .stop_paused_consult(ports.clone(), &consult, &pause, &mut pass)
                    .await;
            } else {
                pending = true;
            }
        }
        if pending {
            self.defer_consult_pause(ports.as_ref());
        }
    }
}

#[derive(Default)]
struct PausePass {
    // A consult may be reachable both from its parent and from the recovery
    // candidates. Share stop proof only within the same durable pause episode.
    stops: std::collections::HashMap<String, bool>,
    resumes: std::collections::HashSet<String>,
}

use crate::campaign::{CampaignPorts, CampaignService};

use crate::consult::runtime::consult_active_turn_marker;
use crate::spec::runtime::SPEC_SLICE_PLAN_REASK_SUBJECT;
use prefrontal_base::clock::now_ms;
use prefrontal_base::llm_runner_consumer::LlmRunnerCancelOutcome;
use prefrontal_base::llm_runner_consumer::LlmRunnerConsumer;
use prefrontal_base::llm_runner_consumer::LlmRunnerLineageRunState;
use prefrontal_base::llm_runner_consumer::LlmRunnerStatusSnapshot;
use prefrontal_base::op_error::ManagerOpError;
use prefrontal_base::schedule_driver_contract::RecoveryRearmSite;
use prefrontal_base::task_lifecycle::work_params::opt_str;
use prefrontal_base::task_lifecycle::work_params::req_str;
use prefrontal_core::consult::types::ConsultKind;
use prefrontal_core::consult::types::ConsultPhase;
use prefrontal_core::consult::types::ConsultRecord;
use prefrontal_core::consult::types::ConsultRole;
use prefrontal_core::consult::types::LlmAttemptRecord;
use prefrontal_core::consult::types::LlmAttemptState;
use prefrontal_core_store::SPEC_RULING_APPLICATION_SUBJECT;
use serde_json::json;
use serde_json::Value;
use std::path::Path;
use std::sync::Arc;

use prefrontal_core::consult::store::ConsultStore;
use prefrontal_core::work_graph::store::WorkGraphStore;

use crate::consult::service_items::consult_attempt_session_bind;

use prefrontal_base::llm_runner_consumer::service_items::mint_uuid_like;
