//! Recover accepted owner instructions that never reached the worker before a
//! run ended, preserving their order in one opening message.

use super::*;

impl LlmRunnerRunState {
    pub fn retire_refused_resume_attempt(&mut self, send_id: &str) {
        if self.unknown_send_ids.contains(send_id)
            || self
                .pending_steers
                .get(send_id)
                .and_then(|pending| pending.request["send_id"].as_str())
                .is_some_and(|wire| self.unknown_send_ids.contains(wire))
        {
            return;
        }
        if let Some(pending) = self.pending_steers.remove(send_id) {
            if let Some(wire_id) = pending.request["send_id"].as_str() {
                self.forget_queued_send(wire_id);
            }
        }
        self.forget_queued_send(send_id);
    }

    pub fn renew_refused_resume_carrier(&mut self, previous: &str, next: &str) {
        // A proven refusal permits a new wire identity, not another copy of
        // the instructions already folded into that resume's frozen payload.
        self.retire_refused_resume_attempt(previous);
        for held in &mut self.held_sends {
            if held.effect_id == previous {
                held.effect_id = next.to_owned();
                // A refused opening can have been frozen while the session
                // looked idle. The new identity must recheck live-run joining.
                request_steer(&mut held.payload);
            }
        }
        if self.folded_sends.remove(previous).is_some() {
            self.folded_sends.insert(next.to_owned(), next.to_owned());
        }
        for carrier in self.folded_sends.values_mut() {
            if carrier == previous {
                *carrier = next.to_owned();
            }
        }
    }

    pub(super) fn finish_unexposed_steer(&mut self, send_id: &str) {
        let effect_id = self
            .pending_steers
            .iter()
            .find(|(_, pending)| pending.request["send_id"] == send_id)
            .map(|(id, _)| id.clone());
        self.complete_folded_send(send_id);
        self.forget_queued_send(send_id);
        self.unknown_send_ids.remove(send_id);
        if let Some(effect_id) = effect_id {
            self.pending_steers.remove(&effect_id);
            self.pending_answer_ids.retain(|id| id != &effect_id);
            self.unknown_send_ids.remove(&effect_id);
            if !self.completed_steers.contains(&effect_id) {
                self.completed_steers.push(effect_id);
            }
        }
    }

    pub(super) fn complete_folded_send(&mut self, send_id: &str) {
        let carrier = self
            .pending_steers
            .iter()
            .find(|(_, pending)| pending.request["send_id"] == send_id)
            .map(|(id, _)| id.as_str())
            .unwrap_or(send_id);
        let mut completed: Vec<_> = self
            .folded_sends
            .iter()
            .filter(|(_, into)| into.as_str() == carrier)
            .map(|(id, _)| id.clone())
            .collect();
        if completed.is_empty() {
            return;
        }
        completed.push(carrier.to_owned());
        for id in completed {
            self.pending_steers.remove(&id);
            self.forget_queued_send(&id);
            if !self.completed_steers.contains(&id) {
                self.completed_steers.push(id);
            }
        }
    }
}

impl LlmRunnerEffectExecutor {
    /// Inspect all outstanding steers before admitting a later opening message.
    /// Keep earlier accepted instructions ahead of later ones; IDs and
    /// reconciliation timing do not establish admission order.
    pub(super) async fn fold_undelivered_steers(
        &self,
        task: &ManagerTaskRecord,
        session: &str,
        effect_id: &str,
        joining_live_run: bool,
        payload: &mut Value,
        state: &mut LlmRunnerRunState,
    ) -> Result<Option<DispatchOutcome>, crate::effect_dispatch::DispatchError> {
        use crate::effect_dispatch::DispatchError;
        // The continuation of a stopped turn goes out alone.
        if worker_catalog::is_continuation_effect(effect_id) {
            return Ok(None);
        }
        if state
            .folded_sends
            .get(effect_id)
            .is_some_and(|carrier| carrier == effect_id)
        {
            if let Some(held) = state
                .held_sends
                .iter()
                .find(|held| held.effect_id == effect_id)
            {
                *payload = held.payload.clone();
            }
            return Ok(None);
        }
        if state
            .folded_sends
            .get(effect_id)
            .is_some_and(|carrier| carrier != effect_id)
        {
            return Ok(Some(
                if state.completed_steers.iter().any(|id| id == effect_id) {
                    DispatchOutcome::Result {
                        result_json:
                            json!({"answer_delivery":"delivered", "confirmation":"folded_opening"})
                                .to_string(),
                    }
                } else {
                    DispatchOutcome::OutcomeUnknown
                },
            ));
        }
        let is_pending = state.pending_steers.contains_key(effect_id);
        // These obsolete sends can still have live receipt records, but must
        // not be copied into a new owner message while the inbox settles them.
        let mut cutover = BTreeSet::new();
        for id in state
            .pending_steers
            .keys()
            .chain(state.held_sends.iter().map(|held| &held.effect_id))
        {
            if self
                .store
                .inbox_owns_legacy_effect(id)
                .map_err(|e| DispatchError::Store(e.to_string()))?
            {
                cutover.insert(id.clone());
            }
        }
        let owner_resume = effect_id.starts_with("owner-resume-");
        let local_held = owner_resume
            && state.held_sends.iter().any(|held| {
                held.effect_id != effect_id
                    && !cutover.contains(&held.effect_id)
                    && !state.pending_steers.contains_key(&held.effect_id)
                    && !state.folded_sends.contains_key(&held.effect_id)
                    && !state.completed_steers.contains(&held.effect_id)
            });
        if (state.pending_steers.is_empty() && !local_held)
            || (!is_pending && joining_live_run && !owner_resume)
            || state
                .pending_steers
                .get(effect_id)
                .is_some_and(|p| p.replaying)
        {
            return Ok(None);
        }
        if self
            .store
            .is_task_paused(&task.background_task_id)
            .map_err(|e| DispatchError::Store(e.to_string()))?
            && !effect_id.starts_with("owner-resume-")
        {
            return Ok(Some(DispatchOutcome::OutcomeUnknown));
        }
        let root = task_project_root(&self.default_project_root, task);
        let candidates: Vec<_> = state
            .pending_steers
            .iter()
            .filter(|(id, _)| !state.folded_sends.contains_key(*id) && !cutover.contains(*id))
            .map(|(id, p)| (id.clone(), p.clone()))
            .collect();
        let mut statuses = BTreeMap::new();
        let mut absent = Vec::new();
        for (id, pending) in candidates {
            if state.unknown_send_ids.contains(&id)
                || pending.request["send_id"]
                    .as_str()
                    .is_some_and(|wire| state.unknown_send_ids.contains(wire))
            {
                continue;
            }
            // A confirmed retraction has already prepared a replacement, but
            // has not handed it over. Fold it under the original effect id.
            if pending.replaying
                && !state
                    .queued_send_ids
                    .iter()
                    .any(|send| pending.request["send_id"] == *send)
            {
                absent.push((id, pending));
                continue;
            }
            let Some(run) = pending.run_id.as_deref() else {
                // Reconcile a lost admission reply using the original send ID,
                // before allowing a later opening message to overtake it.
                if !is_pending && !owner_resume {
                    hold_worker_send(state, effect_id, payload.clone());
                    return Ok(Some(DispatchOutcome::OutcomeUnknown));
                }
                continue;
            };
            if !statuses.contains_key(run) {
                let status = crate::bus::broca_run_events::read_as(
                    "steer_delivery",
                    self.consumer.status_snapshot(&root, session, Some(run)),
                )
                .await
                .map_err(|e| DispatchError::Executor(e.to_string()))?;
                statuses.insert(run.to_owned(), status);
            }
            let status = &statuses[run];
            if !run_state_has_ended(status.state) {
                if !is_pending {
                    hold_worker_send(state, effect_id, payload.clone());
                }
                return Ok(Some(DispatchOutcome::WaitingOnRun {
                    run_id: run.to_owned(),
                }));
            }
            match confirm_terminal_steer_delivery(
                status,
                &id,
                &pending,
                pending.sent_at_ms,
                |from| {
                    crate::bus::broca_run_events::read_as(
                        "steer_delivery",
                        self.consumer
                            .read_page(&root, session, Some(from), READ_LIMIT),
                    )
                },
            )
            .await
            {
                Ok(true) => {
                    state.pending_steers.remove(&id);
                    state.completed_steers.push(id.clone());
                    state.forget_queued_send(&id);
                }
                Ok(false) => absent.push((id, pending)),
                Err(error) => {
                    if session_read_refusal(&error).is_some() {
                        state.unknown_send_ids.insert(id.clone());
                    }
                    if let Some(pending) = state.pending_steers.get_mut(&id) {
                        pending.confirmation_error = Some(error.to_string());
                    }
                    if owner_resume {
                        continue;
                    }
                    if !is_pending {
                        hold_worker_send(state, effect_id, payload.clone());
                    }
                    return Ok(Some(DispatchOutcome::WaitingOnRun {
                        run_id: run.to_owned(),
                    }));
                }
            }
        }
        if (absent.is_empty() && !local_held)
            || state.completed_steers.iter().any(|id| id == effect_id)
        {
            return Ok(None);
        }
        // Older saved records and lost admission replies may lack confirmed
        // order. Send timestamps cannot establish when Broca accepted them.
        absent.sort_by_key(|(id, _)| state.steer_order.iter().position(|ordered| ordered == id));
        if absent.len() > 1 && absent.iter().any(|(id, _)| !state.steer_order.contains(id)) {
            for (id, _) in &absent {
                state.unknown_send_ids.insert(id.clone());
                state.pending_steers.get_mut(id).unwrap().confirmation_error = Some(
                    "Undelivered steer acceptance order is unknown; no instructions were resent"
                        .into(),
                );
            }
            if owner_resume {
                absent.clear();
                if !local_held {
                    return Ok(None);
                }
            } else {
                if !is_pending {
                    hold_worker_send(state, effect_id, payload.clone());
                }
                return Ok(Some(DispatchOutcome::OutcomeUnknown));
            }
        }
        let mut text = String::new();
        for (_, pending) in &absent {
            let time = pending
                .sent_at_ms
                .and_then(chrono::DateTime::from_timestamp_millis)
                .map(|time| time.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
                .unwrap_or_else(|| "time unavailable".into());
            text.push_str(&format!("Earlier instruction from the owner that never reached the worker (sent at {time}):\n{}\n\n", send_prompt(&pending.request)
                .map_err(|e| DispatchError::Executor(e.to_string()))?));
        }
        let held = state.held_sends.clone();
        let mut later: Vec<_> = held
            .iter()
            .filter(|held| {
                !state.completed_steers.contains(&held.effect_id)
                    && !cutover.contains(&held.effect_id)
                    && !state.folded_sends.contains_key(&held.effect_id)
                    && !state.pending_steers.contains_key(&held.effect_id)
                    && !state.unknown_send_ids.contains(&held.effect_id)
                    && !absent.iter().any(|(id, _)| id == &held.effect_id)
                    && (held.effect_id != effect_id
                        || (!is_pending && payload["revive_undelivered_steers"] != true))
            })
            .map(|held| (held.effect_id.clone(), held.payload.clone()))
            .collect();
        if !is_pending
            && payload["revive_undelivered_steers"] != true
            && !later.iter().any(|(id, _)| id == effect_id)
        {
            later.push((effect_id.to_owned(), payload.clone()));
        }
        for (index, (_, newer)) in later.iter().enumerate() {
            text.push_str(if index + 1 == later.len() {
                "Latest instruction from the owner (takes precedence where instructions conflict):\n"
            } else {
                "Later instruction from the owner:\n"
            });
            text.push_str(&send_prompt(newer).map_err(|e| DispatchError::Executor(e.to_string()))?);
            text.push_str("\n\n");
        }
        payload["parts"] = json!([{"type":"text", "text":text}]);
        payload.as_object_mut().unwrap().remove("prompt");
        if !joining_live_run {
            payload
                .as_object_mut()
                .unwrap()
                .remove(SEND_DELIVERY_REQUEST_KEY);
        }
        for (id, _) in &absent {
            if !state.steer_order.contains(id) {
                state.steer_order.push(id.clone());
            }
            if id != effect_id {
                state.folded_sends.insert(id.clone(), effect_id.to_owned());
            }
        }
        for (id, _) in &later {
            if id != effect_id {
                state.folded_sends.insert(id.clone(), effect_id.to_owned());
            }
        }
        // Record the replacement opening send too, even when it carries only one steer.
        state
            .folded_sends
            .insert(effect_id.to_owned(), effect_id.to_owned());
        state
            .held_sends
            .retain(|held| !later.iter().any(|(id, _)| id == &held.effect_id));
        if is_pending {
            let pending = state.pending_steers[effect_id].clone();
            let mut request = pending.request;
            request["prompt"] = json!(text);
            let request = prepare_steer_next_turn_request(
                task,
                self.work_item_title_for_task(task).as_deref(),
                session,
                effect_id,
                payload.clone(),
                &request,
                state,
            )
            .map_err(|e| DispatchError::Executor(e.to_string()))?;
            let pending = state.pending_steers.get_mut(effect_id).unwrap();
            pending.request = request;
            pending.replaying = true;
        }
        // Keep the combined text even if authentication or scope preparation
        // defers this opening before its immutable wire request is journaled.
        if let Some(held) = state
            .held_sends
            .iter_mut()
            .find(|held| held.effect_id == effect_id)
        {
            held.payload = payload.clone();
        } else {
            hold_worker_send(state, effect_id, payload.clone());
        }
        Ok(None)
    }
}
