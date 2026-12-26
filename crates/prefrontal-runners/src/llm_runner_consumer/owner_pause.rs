//! Fence core-owned sends at an owner hold, including work already queued by Broca.

use super::*;
use crate::reconcile_driver::{apply_action, ReconcileStep};
use prefrontal_core::effects::store::EffectStore;
use prefrontal_core::effects::{EffectIntent, EffectStatus, IntentOutcome, ReconcileAction};

impl LlmRunnerRunState {
    /// The run a recorded worker send started, when Broca admitted it into one. A run
    /// keeps the request that started it in `run_sends`; a steer that joined a run
    /// already going never becomes that run's request. Steers are left out here too,
    /// because the run a steer joined, not a run of its own, decides its delivery.
    pub fn admitted_run_for_send(&self, effect_id: &str) -> Option<String> {
        let send = self
            .send_by_id(effect_id)
            .filter(|send| SendDelivery::of_request(&send.request) != SendDelivery::Steer)?;
        self.run_sends
            .iter()
            .find_map(|(run, admitted)| (admitted.send_id == send.send_id).then(|| run.clone()))
    }

    /// Whether the runner holds nothing of the send `effect_id`: it never left, or it came back
    /// undelivered and its replacement hasn't left.
    pub fn send_is_not_out(&self, effect_id: &str) -> bool {
        if self.unknown_send_ids.contains(effect_id)
            || self.completed_steers.iter().any(|id| id == effect_id)
        {
            return false;
        }
        match self.pending_steers.get(effect_id) {
            Some(pending) => {
                pending.replaying
                    && !self
                        .queued_send_ids
                        .iter()
                        .any(|send| pending.request["send_id"] == *send)
            }
            None => self.send_by_id(effect_id).is_none(),
        }
    }

    /// The id under which the runner knows the send `effect_id`.
    fn wire_id_of(&self, effect_id: &str) -> String {
        self.pending_steers
            .get(effect_id)
            .and_then(|pending| pending.request["send_id"].as_str())
            .unwrap_or(effect_id)
            .to_owned()
    }
}

/// Settle a prompt that an open owner pause holds, from the worker's stored run record.
///
/// The reconcile pass neither sends nor asks the runner about an intent a pause holds,
/// so an unsettled prompt whose send had already started a run before the pause would
/// otherwise stay open until the worker is resumed; an account pause can last days.
/// The run Broca admitted for the send shows the worker received it, whatever that run
/// did next: a run that ended on an account limit is the reason for the pause, and the
/// resume continues the same session. Only stored state is read, so nothing is sent
/// again. A send refused at admission, or kept for a refused-send retry, is left to
/// the paths that own those outcomes, as is a tool-permission follow-up. Returns
/// whether this call settled the intent.
pub fn settle_paused_prompt_from_run_record(
    store: &AlfonsoCoreStore,
    intent: &EffectIntent,
    now: i64,
) -> Result<bool, String> {
    if intent.effect_type != "prompt_session"
        || !matches!(
            intent.status,
            EffectStatus::SentPending | EffectStatus::OutcomeUnknown
        )
    {
        return Ok(false);
    }
    let payload: Value = serde_json::from_str(&intent.payload_json).unwrap_or(Value::Null);
    if payload.get("tool_permission_steer_id").is_some() {
        return Ok(false);
    }
    let task = match (intent.task_id.as_deref(), intent.target_session.as_deref()) {
        (Some(id), _) => store.get_task(id),
        (None, Some(session)) => store.get_task_by_session(session),
        (None, None) => return Ok(false),
    }
    .map_err(|error| error.to_string())?;
    let Some(task) = task else {
        return Ok(false);
    };
    let effect_id = intent.effect_id.as_str();
    let state = parse_run_state(&task);
    let admitted_run = state.admitted_run_for_send(effect_id).filter(|_| {
        let wire_id = state
            .send_by_id(effect_id)
            .map(|send| send.send_id.as_str());
        let refused_at_admission = state.last_send_refusal.as_ref().is_some_and(|refusal| {
            refusal.send_id == effect_id || Some(refusal.send_id.as_str()) == wire_id
        });
        let retry_retained = refused_send::read_slot_prompt(&task).is_some_and(|queue| {
            queue
                .refused_sends
                .iter()
                .any(|send| send.effect_id == effect_id)
        });
        !refused_at_admission && !retry_retained
    });
    let confirmation = if state.completed_steers.iter().any(|id| id == effect_id) {
        "steer_journal"
    } else if admitted_run.is_some() {
        "run_status"
    } else {
        return Ok(false);
    };
    if let Some(session) = intent.target_session.as_deref() {
        store
            .record_owned_send_receipt(session, effect_id, false)
            .map_err(|error| error.to_string())?;
    }
    let result_json =
        json!({"answer_delivery": "delivered", "confirmation": confirmation}).to_string();
    let step = apply_action(
        store,
        intent,
        ReconcileAction::Settle(IntentOutcome::Completed { result_json }),
        now,
    )
    .map_err(|error| format!("{error:?}"))?;
    if step == ReconcileStep::Resolved {
        eprintln!(
            "[{PREFRONTAL_MODULE_ID}] prompt {effect_id} of paused task {} already reached the worker ({}); settling completed without resending",
            task.background_task_id,
            admitted_run.as_deref().map_or("steer journal".to_owned(), |run| format!("run {run}")),
        );
    }
    Ok(step == ReconcileStep::Resolved)
}

impl LlmRunnerEffectExecutor {
    pub(super) fn hold_owner_paused_send(
        &self,
        task: &ManagerTaskRecord,
        effect_id: &str,
        payload: &Value,
    ) -> Result<bool, crate::effect_dispatch::DispatchError> {
        let pause = self
            .store
            .get_task_pause(&task.background_task_id)
            .map_err(|error| crate::effect_dispatch::DispatchError::Store(error.to_string()))?;
        let Some(pause) = pause.filter(|pause| pause.resumed_at.is_none()) else {
            return Ok(false);
        };
        if pause.resume_send_id.as_deref() == Some(effect_id) {
            return Ok(false);
        }
        let fresh = self.task_for_session(task.session_id.as_deref().unwrap())?;
        let mut state = parse_run_state(&fresh);
        if state.retired_sends.contains(effect_id) {
            return Ok(false);
        }
        // Already handed-over work stays on its read-only delivery path. Only
        // unsent messages belong in the local queue folded into the resume.
        if state.send_by_id(effect_id).is_none()
            && !state.completed_steers.iter().any(|id| id == effect_id)
            && !state.folded_sends.contains_key(effect_id)
        {
            hold_worker_send(&mut state, effect_id, payload.clone());
            self.update_run_state(&task.background_task_id, state)?;
        }
        Ok(true)
    }

    /// Whether the resume `effect_id`, whose send got no clear answer, started no run, by the run
    /// record or else by the runner. If so, a doubt about it is cleared, so that the same send
    /// can go out again.
    pub async fn resume_started_no_run(
        &self,
        session: &str,
        effect_id: &str,
    ) -> Result<bool, String> {
        let task = self
            .task_for_session(session)
            .map_err(|error| error.to_string())?;
        let lock = self.run_state_lock(&task.background_task_id).await;
        let _guard = lock.lock().await;
        let task = self
            .task_for_session(session)
            .map_err(|error| error.to_string())?;
        let mut state = parse_run_state(&task);
        if state.send_is_not_out(effect_id) {
            return Ok(true);
        }
        let wire_id = state.wire_id_of(effect_id);
        let send = state.send_by_id(&wire_id);
        let root = send
            .and_then(|send| send.project_root.clone())
            .unwrap_or_else(|| task_project_root(&self.default_project_root, &task));
        let target = crate::bus::broca_run_events::read_as(
            "owner_pause",
            self.consumer.read_settled_send_stop_target(
                &root,
                session,
                send.and_then(|send| send.scope.as_ref()),
                &wire_id,
            ),
        )
        .await
        .map_err(|error| error.to_string())?;
        if target != Some(SendStopTarget::Settled) {
            return Ok(false);
        }
        if state.unknown_send_ids.remove(effect_id) | state.unknown_send_ids.remove(&wire_id) {
            self.update_run_state(&task.background_task_id, state)
                .map_err(|error| error.to_string())?;
        }
        Ok(true)
    }

    pub async fn retract_owner_paused_sends(&self, session: &str) -> Result<(), String> {
        let task = self
            .task_for_session(session)
            .map_err(|error| error.to_string())?;
        let lock = self.run_state_lock(&task.background_task_id).await;
        let _guard = lock.lock().await;
        let task = self
            .task_for_session(session)
            .map_err(|error| error.to_string())?;
        let Some(pause) = self
            .store
            .get_task_pause(&task.background_task_id)
            .map_err(|error| error.to_string())?
            .filter(|pause| pause.resumed_at.is_none())
        else {
            return Ok(());
        };
        let mut state = parse_run_state(&task);
        if state.queued_send_ids.is_empty() && state.inbox_queued_sends.is_empty() {
            return Ok(());
        }
        // The person has asked for this one, and the runner starts it when it can.
        let resume = pause
            .resume_send_id
            .filter(|_| pause.operator_resuming)
            .map(|effect_id| state.wire_id_of(&effect_id));
        let retract = self.consumer.mode3_feature_advertised("retract").await;
        // This vector is admission order, unlike the map of pending steers.
        let sends: Vec<_> = state
            .inbox_queued_sends
            .keys()
            .cloned()
            .map(|id| (id, true))
            .chain(state.queued_send_ids.iter().cloned().map(|id| (id, false)))
            .collect();
        let default_root = task_project_root(&self.default_project_root, &task);
        for (send_id, inbox) in sends {
            if resume.as_deref() == Some(send_id.as_str()) {
                continue;
            }
            let send = if inbox {
                state.inbox_queued_sends.get(&send_id)
            } else {
                state.send_by_id(&send_id)
            }
            .cloned();
            let root = send
                .as_ref()
                .and_then(|send| send.project_root.as_deref())
                .unwrap_or(&default_root);
            let scope = send.as_ref().and_then(|send| send.scope.as_ref());
            let read_status = || async {
                crate::bus::broca_run_events::read_as(
                    "owner_pause",
                    self.consumer
                        .read_settled_send_stop_target(root, session, scope, &send_id),
                )
                .await
                .ok()
                .flatten()
            };
            let target = match paused_submissions(&mut state, inbox)
                .get(&send_id)
                .filter(|id| !id.is_empty())
            {
                Some(id) if retract => Some(SendStopTarget::Pending(id.clone())),
                _ => read_status().await,
            };
            let mut session_expired = false;
            let target = match target {
                Some(SendStopTarget::Pending(submission)) => {
                    paused_submissions(&mut state, inbox)
                        .insert(send_id.clone(), submission.clone());
                    self.update_run_state(&task.background_task_id, state.clone())
                        .map_err(|error| error.to_string())?;
                    if !retract {
                        continue;
                    }
                    match self
                        .consumer
                        .retract(root, session, &submission, Some(&send_id))
                        .await
                    {
                        Ok(LlmRunnerRetractOutcome::Retracted) => Some(SendStopTarget::Settled),
                        Ok(LlmRunnerRetractOutcome::Expired) => {
                            session_expired = true;
                            Some(SendStopTarget::Settled)
                        }
                        Ok(
                            LlmRunnerRetractOutcome::AlreadyStarted
                            | LlmRunnerRetractOutcome::NotPending,
                        ) => read_status().await,
                        Err(_) => continue,
                    }
                }
                target => target,
            };
            let delivered = match target {
                Some(
                    SendStopTarget::Started(_)
                    | SendStopTarget::Finished(_)
                    | SendStopTarget::DeliveredWithoutRun,
                ) => true,
                Some(SendStopTarget::Settled) => false,
                Some(SendStopTarget::Pending(id)) => {
                    paused_submissions(&mut state, inbox).insert(send_id.clone(), id);
                    self.update_run_state(&task.background_task_id, state.clone())
                        .map_err(|error| error.to_string())?;
                    continue;
                }
                None => continue,
            };
            if inbox {
                state.inbox_queued_sends.remove(&send_id);
                state.inbox_queued_submissions.remove(&send_id);
                self.update_run_state(&task.background_task_id, state.clone())
                    .map_err(|error| error.to_string())?;
                continue;
            }
            let effect_id = state
                .pending_steers
                .iter()
                .find(|(_, pending)| pending.request["send_id"] == send_id)
                .map(|(id, _)| id.clone())
                .unwrap_or_else(|| send_id.clone());
            if delivered || session_expired {
                // Do not replay a steer that already reached a run or whose session is gone.
                state.complete_folded_send(&send_id);
                state.forget_queued_send(&send_id);
                state.pending_steers.remove(&effect_id);
                state.pending_answer_ids.retain(|id| id != &effect_id);
                if !state.completed_steers.contains(&effect_id) {
                    state.completed_steers.push(effect_id.clone());
                }
                state.unknown_send_ids.remove(&send_id);
                state.unknown_send_ids.remove(&effect_id);
                self.update_run_state(&task.background_task_id, state.clone())
                    .map_err(|error| error.to_string())?;
                continue;
            }
            let Some(send) = send else { continue };
            let payload = self
                .store
                .get_intent(&effect_id)
                .map_err(|error| error.to_string())?
                .and_then(|intent| serde_json::from_str(&intent.payload_json).ok())
                .unwrap_or_else(|| send.request.as_ref().clone());
            let request = prepare_steer_next_turn_request(
                &task,
                self.work_item_title_for_task(&task).as_deref(),
                session,
                &effect_id,
                payload,
                &send.request,
                &state,
            )
            .map_err(|error| error.to_string())?;
            state.rearm_not_delivered(&effect_id, &send, request);
            state.unknown_send_ids.remove(&send_id);
            state.unknown_send_ids.remove(&effect_id);
            if !state.steer_order.contains(&effect_id) {
                state.steer_order.push(effect_id);
            }
            // Persist each proven retraction before attempting another one.
            self.update_run_state(&task.background_task_id, state.clone())
                .map_err(|error| error.to_string())?;
        }
        Ok(())
    }
}

fn paused_submissions(state: &mut LlmRunnerRunState, inbox: bool) -> &mut BTreeMap<String, String> {
    if inbox {
        &mut state.inbox_queued_submissions
    } else {
        &mut state.send_submissions
    }
}
