//! Admission evidence is independent of run liveness. An unknown send is only
//! proof of non-delivery when every admission call was definitely refused.

use super::*;

pub(super) mod shared_request {
    use super::*;

    pub fn serialize<S: serde::Serializer>(
        value: &Arc<Value>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        value.as_ref().serialize(serializer)
    }

    pub fn deserialize<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Arc<Value>, D::Error> {
        Value::deserialize(deserializer).map(Arc::new)
    }
}
use prefrontal_core::manager::store::ManagerTaskStore;

/// The answer to a send whose refusal is stored.
pub(super) fn refused_response(refusal: &Value) -> LlmRunnerSendResponse {
    LlmRunnerSendResponse::NotDelivered {
        reason: refusal["code"]
            .as_str()
            .unwrap_or("send_refused")
            .to_owned(),
    }
}

impl LlmRunnerConsumer {
    /// Follow one send by its send id and keep the delivery receipt:
    /// `session.send_status` when the runner advertises it, else `request` again under
    /// the same send id, which an older runner answers from its journal
    /// without admitting anything twice. A `pending` answer is read again until
    /// the 5-second deadline, as [`Self::follow_send`] does, but a deadline
    /// with no answer is reported as [`LlmRunnerSendFollow::TimedOut`] rather
    /// than as the `unknown` outcome Broca reports. Nothing here touches a worker's run state.
    pub async fn follow_send_receipt(
        &self,
        root: &Path,
        session: &str,
        scope: Option<&subc_client_rs::ScopeSelector>,
        request: &Value,
    ) -> Result<LlmRunnerSendFollow, LlmRunnerConsumerError> {
        self.follow_send_receipt_inner(root, session, scope, request, true)
            .await
    }

    async fn follow_send_receipt_inner(
        &self,
        root: &Path,
        session: &str,
        scope: Option<&subc_client_rs::ScopeSelector>,
        request: &Value,
        in_flight: bool,
    ) -> Result<LlmRunnerSendFollow, LlmRunnerConsumerError> {
        let send_id = request["send_id"]
            .as_str()
            .ok_or_else(|| msg("followed send has no send_id"))?;
        let (method, params) = if self
            .mode3_feature_advertised(cortexkit_role_llm_runner::capabilities::SEND_STATUS)
            .await
        {
            (
                cortexkit_role_llm_runner::ops::SESSION_SEND_STATUS,
                serde_json::to_value(
                    cortexkit_role_llm_runner::send_status::SendStatusRequest::new(send_id),
                )
                .expect("send status serializes"),
            )
        } else if in_flight {
            (OP_SESSION_SEND, request.clone())
        } else {
            return Ok(LlmRunnerSendFollow::TimedOut);
        };
        let mut answer = follow_receipts_within_deadline(
            || {
                let params = params.clone();
                async move {
                    match self.send_call(root, session, scope, method, params).await {
                        Ok(bytes) => self
                            .decode_live_reply::<LlmRunnerSendReply>(method, &bytes)
                            .await
                            .map(LlmRunnerSendFollow::Reply),
                        Err(CallError::Module(body)) if body.code == "unknown_send" => {
                            Ok(LlmRunnerSendFollow::UnknownSend)
                        }
                        Err(CallError::Module(body)) => Err(mapped_module_error(method, body)),
                        Err(error) => Err(msg(format!("{method}: {error}"))),
                    }
                }
            },
            |follow| {
                matches!(
                    follow,
                    LlmRunnerSendFollow::Reply(LlmRunnerSendReply {
                        response: LlmRunnerSendResponse::Pending { .. },
                        delivered: None,
                        ..
                    })
                )
            },
        )
        .await?;
        if let Some(LlmRunnerSendFollow::Reply(reply)) = &mut answer {
            self.check_inbox_send_reply(root, session, scope, reply, in_flight)
                .await?;
            if in_flight {
                self.resolve_send_evidence(root, session, send_id, &reply.response)
                    .await;
                if reply.delivered.is_some() {
                    self.clear_owned_send_receipt(session, send_id);
                }
            }
        }
        Ok(answer.unwrap_or(LlmRunnerSendFollow::TimedOut))
    }

    /// A finished admission may own an errored run without having written an inbox
    /// message. Retry only when the run error proves non-delivery.
    pub(super) async fn check_inbox_send_reply(
        &self,
        root: &Path,
        session: &str,
        scope: Option<&subc_client_rs::ScopeSelector>,
        reply: &mut LlmRunnerSendReply,
        record_movement: bool,
    ) -> Result<(), LlmRunnerConsumerError> {
        let LlmRunnerSendResponse::Finished { run_id, reason } = &reply.response else {
            return Ok(());
        };
        if reason != "error" || reply.delivered.is_some() {
            return Ok(());
        }
        let status = self
            .status_snapshot_in_inner(root, session, Some(run_id), scope, record_movement)
            .await?;
        if status.state == Some(LlmRunnerLineageRunState::Error) {
            if let Some(refusal) = status
                .error
                .as_ref()
                .and_then(refusal_rule::prewrite_run_refusal)
            {
                reply.response = LlmRunnerSendResponse::NotDelivered {
                    reason: refusal.code,
                };
            }
        }
        Ok(())
    }

    pub fn clear_owned_send_receipt(&self, session: &str, send_id: &str) {
        if let Some(store) = self.worker_store.as_ref() {
            if let Err(error) = store.record_owned_send_receipt(session, send_id, false) {
                tracing::error!(%error, session, send_id, "could not record send admission");
            }
        }
    }

    pub(super) fn remember_abort_reply(
        &self,
        session: &str,
        method: &str,
        params: &Value,
        reply: &Result<Vec<u8>, CallError>,
    ) {
        let acknowledged = method == OP_RUN_CANCEL
            && matches!(reply, Ok(bytes) if matches!(
                parse_envelope(method, bytes).and_then(|value| parse_cancel_reply(&value)),
                Ok(CancelReply::Ack)
            ));
        if let Some(run) = params["run_id"].as_str().filter(|_| acknowledged) {
            self.remember_cancelled_run(session, run);
        }
    }

    pub(super) fn remember_retract_reply(
        &self,
        session: &str,
        send_id: Option<&str>,
        reply: &Result<Vec<u8>, CallError>,
    ) {
        let settled = matches!(reply, Err(CallError::Module(body)) if body.code == cortexkit_role_llm_runner::errors::EXPIRED)
            || matches!(reply, Ok(bytes) if matches!(
                parse_envelope::<LlmRunnerRetractOutcome>(OP_SESSION_RETRACT, bytes),
                Ok(LlmRunnerRetractOutcome::Retracted)
            ));
        if let Some(send_id) = send_id.filter(|_| settled) {
            self.clear_owned_send_receipt(session, send_id);
        }
    }

    pub(super) fn remember_cancelled_run(&self, session: &str, run: &str) {
        if let Some(store) = self.worker_store.as_ref() {
            if let Err(error) = store.mark_owned_run_cancelled(session, run, now_ms()) {
                tracing::warn!(%error, session, run, "the runner cancelled this run, but prefrontal could not record it; its liveness record still shows the run live");
            }
        }
    }

    pub(super) fn remember_owned_runner(&self, session: &str, snapshot: &LlmRunnerStatusSnapshot) {
        let (Some(store), Some(run), Some(state)) = (
            self.worker_store.as_ref(),
            snapshot.run_id.as_deref(),
            snapshot.state,
        ) else {
            return;
        };
        let state = serde_json::to_value(state).unwrap_or(Value::Null);
        let Some(state) = state.as_str() else {
            return;
        };
        let step_at = snapshot.step.as_ref().map(|step| {
            step.started_at_ms
                .max(step.attempt_started_at_ms)
                .max(step.last_content_at_ms.unwrap_or(0))
        });
        if let Err(error) = store.observe_owned_runner(session, run, state, step_at, now_ms()) {
            tracing::error!(%error, session, "could not record runner movement");
        }
    }

    pub async fn known_send_refusal(
        &self,
        root: &Path,
        session: &str,
        send_id: &str,
    ) -> Result<Option<Value>, LlmRunnerConsumerError> {
        if let Some(evidence) = self.send_evidence.lock().await.get(&(
            root.to_owned(),
            session.to_owned(),
            send_id.to_owned(),
        )) {
            return Ok(evidence.clone());
        }
        let refusal = self
            .worker_store
            .as_ref()
            .map(|store| store.attempt_broca_refusal(session, send_id))
            .transpose()
            .map_err(|error| msg(error.to_string()))
            .map(|raw| {
                raw.flatten()
                    .and_then(|raw| serde_json::from_str(&raw).ok())
            })?;
        if refusal.is_some() {
            return Ok(refusal);
        }
        if let Some(store) = self.worker_store.as_ref() {
            if let Some(task) = store
                .get_task_by_session(session)
                .map_err(|error| msg(error.to_string()))?
            {
                let state = parse_run_state(&task);
                if state.admission_refused(send_id) {
                    return Ok(state
                        .last_send_refusal
                        .map(|refusal| json!({"code":"send_refused", "message":refusal.reason})));
                }
                // The queue keeps the refusal of the send before a continuation. Once the
                // continuation is on its way, that refusal says nothing about it.
                let continuation_sent = refused_continuation::effect_of(send_id).is_some()
                    && state.queued_send_ids.iter().any(|id| id == send_id);
                if continuation_sent
                    || state.unknown_send_ids.contains(send_id)
                    || state.send_submissions.contains_key(send_id)
                    || state.run_sends.values().any(|send| send.send_id == send_id)
                {
                    return Ok(None);
                }
                return Ok(refused_send::read_slot_prompt(&task).and_then(|queue| {
                    queue
                        .refused_sends
                        .into_iter()
                        .find(|send| send.recorded.send_id == send_id)
                        .map(|send| send.refusal)
                }));
            }
        }
        Ok(None)
    }

    pub async fn begin_send_evidence(
        &self,
        root: &Path,
        session: &str,
        send_id: &str,
    ) -> Result<bool, CallError> {
        let key = (root.to_owned(), session.to_owned(), send_id.to_owned());
        let prior = self.send_evidence.lock().await.get(&key).cloned();
        let may_have_accepted = self.prepare_send_evidence(session, send_id, prior, false)?;
        self.send_evidence.lock().await.insert(key, None);
        Ok(may_have_accepted)
    }

    pub(super) fn begin_send_evidence_locked(
        &self,
        root: &Path,
        session: &str,
        send_id: &str,
        evidence: &mut BTreeMap<(PathBuf, String, String), Option<Value>>,
        newly_journaled: bool,
    ) -> Result<bool, CallError> {
        let key = (root.to_owned(), session.to_owned(), send_id.to_owned());
        let prior = evidence.get(&key).cloned();
        let may_have_accepted =
            self.prepare_send_evidence(session, send_id, prior, newly_journaled)?;
        evidence.insert(key, None);
        Ok(may_have_accepted)
    }

    fn prepare_send_evidence(
        &self,
        session: &str,
        send_id: &str,
        prior: Option<Option<Value>>,
        newly_journaled: bool,
    ) -> Result<bool, CallError> {
        let stored_refusal = self
            .worker_store
            .as_ref()
            .map(|store| store.attempt_broca_refusal(session, send_id))
            .transpose()
            .map_err(|e| CallError::NotSent(Box::new(msg(e.to_string()))))?
            .flatten();
        // A stored decline is final even after a restart. Do not clear the
        // evidence and repeat these bytes as an ambiguous send.
        let prior_refusal = prior.as_ref().and_then(Option::as_ref);
        let stored = stored_refusal
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok());
        if let Some(refusal) = prior_refusal
            .into_iter()
            .chain(stored.as_ref())
            .find(|row| super::spend_limit::refusal_declined(row))
        {
            let mut body = subc_protocol::ErrorBody::new(
                cortexkit_role_llm_runner::errors::SPEND_LIMIT_REACHED,
                refusal["message"]
                    .as_str()
                    .unwrap_or(super::spend_limit::DECLINED_REQUEST),
            );
            body.detail = refusal.get("detail").cloned();
            return Err(CallError::Module(body));
        }
        let may_have_accepted = match prior {
            Some(evidence) => evidence.is_none(),
            // A journal entry written for this call cannot prove an earlier send.
            None if newly_journaled => false,
            None => {
                if let Some(store) = self.worker_store.as_ref() {
                    store
                        .pending_attempt_broca_request(session, send_id)
                        .map_err(|e| CallError::NotSent(Box::new(msg(e.to_string()))))?
                        .is_some()
                        && stored_refusal.is_none()
                } else {
                    false
                }
            }
        };
        // Clear the refusal before dispatch: cancellation or a lost reply must
        // not leave a prior refusal masquerading as proof this call sent nothing.
        if let Some(store) = self
            .worker_store
            .as_ref()
            .filter(|_| stored_refusal.is_some())
        {
            store
                .record_attempt_broca_refusal(session, send_id, None)
                .map_err(|e| CallError::NotSent(Box::new(msg(e.to_string()))))?;
        }
        Ok(may_have_accepted)
    }

    pub(super) async fn finish_send_evidence(
        &self,
        root: &Path,
        session: &str,
        send_id: &str,
        may_have_accepted: bool,
        result: &Result<Vec<u8>, CallError>,
    ) -> Result<(), CallError> {
        if let Ok(bytes) = result {
            if let Ok(reply) = self
                .decode_live_reply::<LlmRunnerSendReply>(OP_SESSION_SEND, bytes)
                .await
            {
                self.resolve_send_evidence(root, session, send_id, &reply.response)
                    .await;
                self.record_spend_refusal_receipt(session, send_id, &reply)
                    .map_err(|error| CallError::NotSent(Box::new(error)))?;
            }
        }
        if let Err(CallError::Module(body)) = result {
            if !may_have_accepted
                || matches!(
                    super::spend_limit::SpendLimitEvidence::from_refusal(
                        &body.code,
                        body.detail.as_ref()
                    ),
                    super::spend_limit::SpendLimitEvidence::Declined { .. }
                )
            {
                let refusal = json!({"code":body.code,"message":body.message,"detail":body.detail});
                if let Some(store) = self.worker_store.as_ref() {
                    store.record_owned_send_refusal(session, send_id, &json!({"code":body.code,"class":body.detail.as_ref().and_then(|d|d.get("class"))}))
                        .map_err(|e| CallError::NotSent(Box::new(msg(e.to_string()))))?;
                    store
                        .record_attempt_broca_refusal(session, send_id, Some(&refusal.to_string()))
                        .map_err(|e| CallError::NotSent(Box::new(msg(e.to_string()))))?;
                }
                self.send_evidence.lock().await.insert(
                    (root.to_owned(), session.to_owned(), send_id.to_owned()),
                    Some(refusal),
                );
            }
        }
        Ok(())
    }

    /// Keep a terminal spending receipt in the same journal as direct refusals.
    /// Consult recovery otherwise keeps only the receipt's state and reason.
    pub(super) fn record_spend_refusal_receipt(
        &self,
        session: &str,
        send_id: &str,
        reply: &LlmRunnerSendReply,
    ) -> Result<(), LlmRunnerConsumerError> {
        if matches!(
            super::spend_limit::SpendLimitEvidence::from_receipt(reply),
            super::spend_limit::SpendLimitEvidence::NoLimit
        ) {
            return Ok(());
        }
        if let Some(store) = self.worker_store.as_ref() {
            let refusal = json!({
                "code": cortexkit_role_llm_runner::errors::SPEND_LIMIT_REACHED,
                "detail": reply.correlation.spend_limit_detail,
            });
            store
                .record_attempt_broca_refusal(session, send_id, Some(&refusal.to_string()))
                .map_err(|error| msg(error.to_string()))?;
        }
        Ok(())
    }

    pub(super) async fn resolve_send_evidence(
        &self,
        root: &Path,
        session: &str,
        send_id: &str,
        response: &LlmRunnerSendResponse,
    ) {
        if let Some(store) = self.worker_store.as_ref() {
            if !matches!(response, LlmRunnerSendResponse::Unknown) {
                if let Err(error) = store.record_owned_send_receipt(
                    session,
                    send_id,
                    matches!(response, LlmRunnerSendResponse::Pending { .. }),
                ) {
                    tracing::error!(%error, session, send_id, "could not record send admission");
                }
            }
        }
        if let (Some(store), Some(run)) = (self.worker_store.as_ref(), response.run_id()) {
            if matches!(response, LlmRunnerSendResponse::Active { .. }) {
                if let Err(error) = store.record_owned_run_start(session, run, now_ms()) {
                    tracing::error!(%error, session, "could not record admitted run movement");
                }
            }
        }
        if response.run_id().is_some()
            || matches!(response, LlmRunnerSendResponse::NotDelivered { .. })
        {
            self.send_evidence.lock().await.remove(&(
                root.to_owned(),
                session.to_owned(),
                send_id.to_owned(),
            ));
        }
    }

    pub async fn forget_session_send_evidence(&self, root: &Path, session: &str) {
        self.send_evidence.lock().await.retain(|(r, s, _), _| {
            r != root || unwrap_broca_session(s) != unwrap_broca_session(session)
        });
        self.queued_send_polls
            .lock()
            .unwrap()
            .retain(|(r, s, _), _| {
                r != root || unwrap_broca_session(s) != unwrap_broca_session(session)
            });
    }

    pub async fn prune_terminal_send_evidence(&self) -> Result<(), LlmRunnerConsumerError> {
        let Some(store) = self.worker_store.as_ref() else {
            return Ok(());
        };
        let mut evidence = self.send_evidence.lock().await;
        let mut raw = self.raw_send_requests.lock().await;
        let mut polls = self.queued_send_polls.lock().unwrap();
        let mut keys: BTreeSet<_> = evidence.keys().chain(polls.keys()).cloned().collect();
        keys.extend(raw.iter().flat_map(|((root, session), sends)| {
            sends
                .keys()
                .map(move |send| (root.clone(), session.clone(), send.clone()))
        }));
        for key in keys {
            if store
                .broca_send_owner_is_terminal(&key.1, &key.2)
                .map_err(|error| msg(error.to_string()))?
            {
                evidence.remove(&key);
                polls.remove(&key);
                let (root, session, send) = key;
                let session_key = (root, session);
                if let Some(sends) = raw.get_mut(&session_key) {
                    sends.remove(&send);
                    if sends.is_empty() {
                        raw.remove(&session_key);
                    }
                }
            }
        }
        Ok(())
    }
}

impl LlmRunnerEffectExecutor {
    /// Follow an inbox delivery to worker task `task_id` by its send id: see
    /// [`LlmRunnerConsumer::follow_send_receipt`].
    /// The steering groups the connected runner advertises, as the inbox
    /// scheduler's claim reads them: `{"steer": bool, "delivery_order": bool}`.
    /// Read from the cached role description only; an unread description
    /// advertises nothing, so no claim is made until it has been read.
    pub fn inbox_runner_capabilities(&self) -> Value {
        inbox_runner_capabilities_of(self.consumer.cached_role_description().as_deref())
    }

    /// The task's project root and bound session, under its live worker scope
    /// when the worker sent under a scope.
    pub(super) async fn inbox_route(
        &self,
        task: &ManagerTaskRecord,
        scoped_sends: bool,
    ) -> Result<(PathBuf, String, Option<subc_client_rs::ScopeSelector>), LlmRunnerConsumerError>
    {
        let task_id = &task.background_task_id;
        let session = task
            .session_id
            .clone()
            .filter(|session| !session.is_empty())
            .ok_or_else(|| msg(format!("worker task {task_id} has no session")))?;
        let scope = if scoped_sends {
            Some(self.send_scope(task).await.map_err(msg)?)
        } else {
            None
        };
        Ok((
            task_project_root(&self.default_project_root, task),
            session,
            scope,
        ))
    }

    pub async fn inbox_follow(
        &self,
        task_id: &str,
        request: &Value,
    ) -> Result<LlmRunnerSendFollow, LlmRunnerConsumerError> {
        use prefrontal_core_store::awaited_work::delivery::IDLE_RESULT_TURN_MODE;

        if self.placement().module == "broca" {
            if let Some(attempt) = self
                .store
                .inbox_send_metadata(request["send_id"].as_str().unwrap_or_default())
                .map_err(|e| msg(e.to_string()))?
                .filter(|attempt| attempt.delivery_mode == IDLE_RESULT_TURN_MODE)
            {
                if let Some(session) =
                    prefrontal_core_store::address_value_session(&attempt.address)
                {
                    return self
                        .inbox_follow_status(task_id, session.as_str(), request)
                        .await;
                }
                return Ok(LlmRunnerSendFollow::TimedOut);
            }
        }
        let snapshot = self
            .inbox_task_snapshot(task_id)?
            .ok_or_else(|| msg(format!("worker task {task_id} not found")))?;
        let state = parse_run_state(&snapshot.task);
        let (root, session, scope) = self.inbox_route(&snapshot.task, state.scoped_sends).await?;
        let handoff = self.run_state_lock(&inbox_handoff_lock_key(task_id)).await;
        let _handoff_guard = handoff.lock().await;
        let lock = self.run_state_lock(task_id).await;
        let guard = lock.lock().await;
        if self
            .store
            .is_task_paused(task_id)
            .map_err(|error| msg(error.to_string()))?
        {
            return Ok(LlmRunnerSendFollow::TimedOut);
        }
        drop(guard);
        self.inbox_follow_inner(
            snapshot,
            Some(state),
            (&root, &session, scope.as_ref()),
            request,
            true,
        )
        .await
    }

    /// Read the original session as its owner, even if the worker has been
    /// paused or its live sending scope has ended. Never replay the send.
    pub async fn inbox_follow_status(
        &self,
        task_id: &str,
        original_session: &str,
        request: &Value,
    ) -> Result<LlmRunnerSendFollow, LlmRunnerConsumerError> {
        let Some(snapshot) = self.inbox_task_snapshot(task_id)? else {
            return Ok(LlmRunnerSendFollow::TimedOut);
        };
        if snapshot.task.session_id.as_deref() != Some(original_session) {
            return Ok(LlmRunnerSendFollow::TimedOut);
        }
        let root = task_project_root(&self.default_project_root, &snapshot.task);
        self.inbox_follow_inner(
            snapshot,
            None,
            (&root, original_session, None),
            request,
            false,
        )
        .await
    }

    /// Read one inbox send's status by its ID, once, and never repeat the send.
    /// `None` when the runner has no status call or the worker left the
    /// session. An unknown send ID is reported as such: it proves nothing, so
    /// the worker's run state keeps what it recorded about the send.
    pub async fn inbox_read_status(
        &self,
        task_id: &str,
        original_session: &str,
        request: &Value,
        sending: bool,
    ) -> Result<Option<LlmRunnerSendFollow>, LlmRunnerConsumerError> {
        let Some(snapshot) = self.inbox_task_snapshot(task_id)? else {
            return Ok(None);
        };
        if snapshot.task.session_id.as_deref() != Some(original_session) {
            return Ok(None);
        }
        let send_id = request["send_id"]
            .as_str()
            .ok_or_else(|| msg("followed send has no send_id"))?;
        // An owner's pause retracts sends that are still open. Leave those to it.
        let handoff = self.run_state_lock(&inbox_handoff_lock_key(task_id)).await;
        let _handoff_guard = if sending {
            let guard = handoff.lock().await;
            if self
                .store
                .is_task_paused(task_id)
                .map_err(|error| msg(error.to_string()))?
            {
                return Ok(None);
            }
            Some(guard)
        } else {
            None
        };
        let root = task_project_root(&self.default_project_root, &snapshot.task);
        let route = (root.as_path(), original_session, None);
        let follow = crate::bus::broca_run_events::read_as(
            "inbox_delivery",
            self.consumer
                .read_send_status_once(&root, original_session, None, send_id),
        )
        .await?;
        let Some(LlmRunnerSendFollow::Reply(mut reply)) = follow else {
            return Ok(follow);
        };
        self.consumer
            .check_inbox_send_reply(&root, original_session, None, &mut reply, sending)
            .await?;
        self.record_inbox_follow(
            snapshot,
            None,
            route,
            request,
            LlmRunnerSendFollow::Reply(reply),
            sending,
        )
        .await
        .map(Some)
    }

    fn inbox_task_snapshot(
        &self,
        task_id: &str,
    ) -> Result<Option<prefrontal_core_store::task_read::TaskReadSnapshot>, LlmRunnerConsumerError>
    {
        use prefrontal_core_store::task_read::{TaskRead, TaskReadKey};
        match self
            .store
            .task_read_if_changed(TaskReadKey::Id(task_id), None)
            .map_err(|error| msg(error.to_string()))?
        {
            TaskRead::Missing => Ok(None),
            TaskRead::Changed(snapshot) => Ok(Some(*snapshot)),
            _ => unreachable!("an initial task read has no prior revision"),
        }
    }

    async fn inbox_follow_inner(
        &self,
        snapshot: prefrontal_core_store::task_read::TaskReadSnapshot,
        state: Option<LlmRunnerRunState>,
        route: (&Path, &str, Option<&subc_client_rs::ScopeSelector>),
        request: &Value,
        allow_replay: bool,
    ) -> Result<LlmRunnerSendFollow, LlmRunnerConsumerError> {
        let (root, session, scope) = route;
        let follow = match crate::bus::broca_run_events::read_as(
            "inbox_delivery",
            self.consumer
                .follow_send_receipt_inner(root, session, scope, request, allow_replay),
        )
        .await
        {
            Ok(follow) => follow,
            Err(error) => {
                if matches!(&error, LlmRunnerConsumerError::Module { code, message, detail, .. }
                    if refusal_rule::send_retracted(code) || refusal_rule::prewrite_refusal(code, message, detail.as_ref()))
                {
                    // This follow can settle a refusal whose direct cleanup
                    // could not commit. Preserve the runner's error for inbox policy.
                    self.record_inbox_follow(
                        snapshot,
                        state,
                        route,
                        request,
                        LlmRunnerSendFollow::UnknownSend,
                        allow_replay,
                    )
                    .await?;
                }
                return Err(error);
            }
        };
        if matches!(follow, LlmRunnerSendFollow::TimedOut) {
            return Ok(follow);
        }
        self.record_inbox_follow(snapshot, state, route, request, follow, allow_replay)
            .await
    }

    /// Fold an answer about an inbox send into the worker's run state.
    /// `in_flight` is false once the send's attempt settled without proof.
    async fn record_inbox_follow(
        &self,
        snapshot: prefrontal_core_store::task_read::TaskReadSnapshot,
        mut state: Option<LlmRunnerRunState>,
        route: (&Path, &str, Option<&subc_client_rs::ScopeSelector>),
        request: &Value,
        mut follow: LlmRunnerSendFollow,
        in_flight: bool,
    ) -> Result<LlmRunnerSendFollow, LlmRunnerConsumerError> {
        use prefrontal_core_store::task_read::{TaskRead, TaskReadKey};
        let task_id = snapshot.task.background_task_id.as_str();
        let session = route.1;
        let lock = self.run_state_lock(task_id).await;
        let _guard = lock.lock().await;
        // Control events may have edited the run while Broca was answering. Reuse
        // the route's decode only while it still describes the current task.
        let fresh_task;
        let task = match self.store.task_read_if_changed_from(TaskReadKey::Id(task_id), Some((&snapshot.revision, &snapshot.task)))
            .map_err(|error| msg(error.to_string()))? {
            TaskRead::Unchanged => &snapshot.task,
            TaskRead::Changed(fresh) => {
                state = None;
                fresh_task = fresh.task;
                &fresh_task
            }
            TaskRead::Clocks(fresh) => {
                if let Some(state) = state.as_mut() {
                    state.last_active_status_at = fresh.last_active_status_at;
                    state.last_control_event_at = fresh.last_control_event_at;
                }
                fresh_task = fresh.task;
                &fresh_task
            }
            TaskRead::Missing if !in_flight => return Ok(LlmRunnerSendFollow::TimedOut),
            TaskRead::Missing => return Err(msg("the worker's record was removed while core recorded Broca's reply to a queued message")),
        };
        if !in_flight && task.session_id.as_deref() != Some(session) {
            return Ok(LlmRunnerSendFollow::TimedOut);
        }
        let unknown = LlmRunnerSendReply::observed(LlmRunnerSendResponse::NotDelivered {
            reason: "unknown_send".into(),
        });
        let reply = match &mut follow {
            LlmRunnerSendFollow::Reply(reply) => {
                if !self.record_inbox_rpc_reply(request, reply, false)? {
                    return Ok(LlmRunnerSendFollow::TimedOut);
                }
                reply
            }
            LlmRunnerSendFollow::UnknownSend => &unknown,
            LlmRunnerSendFollow::TimedOut => unreachable!(),
        };
        if in_flight
            || reply.delivered.is_some()
            || matches!(
                reply.response,
                LlmRunnerSendResponse::Pending { .. } | LlmRunnerSendResponse::NotDelivered { .. }
            )
        {
            self.save_inbox_run_reply(
                task,
                state.unwrap_or_else(|| parse_run_state(task)),
                route,
                request,
                (reply, b"{}".as_slice()),
                in_flight,
            )
            .await?;
        }
        Ok(follow)
    }

    pub(super) fn record_inbox_rpc_reply(
        &self,
        request: &Value,
        reply: &mut LlmRunnerSendReply,
        send_returned: bool,
    ) -> Result<bool, LlmRunnerConsumerError> {
        use prefrontal_core_store::awaited_work::delivery::IDLE_RESULT_TURN_MODE;

        let Some(send_id) = request["send_id"].as_str() else {
            return Ok(true);
        };
        let Some(attempt) = self
            .store
            .inbox_send_metadata(send_id)
            .map_err(|e| msg(e.to_string()))?
        else {
            return Ok(true);
        };
        if send_returned {
            self.store
                .inbox_mark_send_returned(&attempt.attempt_id, now_ms())
                .map_err(|e| msg(e.to_string()))?;
        }
        if attempt.delivery_mode != IDLE_RESULT_TURN_MODE || self.placement().module != "broca" {
            return Ok(true);
        }
        let run_id = if reply.delivered.is_some() {
            reply.response.run_id()
        } else {
            reply.unreceipted_run_id.as_deref()
        };
        let Some(run_id) = run_id.filter(|id| !id.is_empty()) else {
            return Ok(true);
        };
        if attempt
            .runner_run_id
            .as_deref()
            .is_some_and(|expected| expected != run_id)
        {
            return Ok(false);
        }
        // A Broca-owned plain send supplies the input of the run it starts.
        // An allocated run awaiting hand-over is not delivery yet.
        let delivered_turn = reply.delivered.is_none()
            && (matches!(reply.response, LlmRunnerSendResponse::Active { .. })
                || matches!(&reply.response, LlmRunnerSendResponse::Finished { reason, .. } if reason == "completed"));
        let allocated = matches!(&reply.response, LlmRunnerSendResponse::Pending { submission_id, .. } if submission_id.as_ref().is_none_or(|id| !id.is_empty()));
        if (delivered_turn || allocated || reply.delivered == Some(LlmRunnerDeliveredAs::Turn))
            && attempt.runner_run_id.is_none()
            && !self
                .store
                .inbox_record_runner_run(&attempt.attempt_id, run_id)
                .map_err(|e| msg(e.to_string()))?
        {
            return Ok(false);
        }
        if delivered_turn {
            reply.delivered = Some(LlmRunnerDeliveredAs::Turn);
        }
        Ok(true)
    }

    pub(super) async fn worker_inbox_send_result(
        &self,
        task_id: &str,
        session: &str,
        request: &Value,
        answer: Result<Vec<u8>, CallError>,
    ) -> Result<Vec<u8>, LlmRunnerConsumerError> {
        let body = match answer {
            Ok(bytes) => return Ok(bytes),
            Err(CallError::Module(body)) => body,
            Err(other) => return Err(msg(format!("{OP_SESSION_SEND}: {other}"))),
        };
        let settings_refusal =
            refusal_rule::join_settings_refusal(&body.code, body.detail.as_ref());
        let reason = body.code.clone();
        let error = mapped_module_error(OP_SESSION_SEND, body);
        if settings_refusal
            || matches!(
                crate::inbox::broca::send_error_verdict(&error),
                crate::inbox::broca::BrocaVerdict::Unsent(_)
            )
        {
            let lock = self.run_state_lock(task_id).await;
            let _guard = lock.lock().await;
            if let Some(task) = self
                .store
                .get_task(task_id)
                .map_err(|error| msg(error.to_string()))?
                .filter(|task| task.session_id.as_deref() == Some(session))
            {
                let mut state = parse_run_state(&task);
                let reply =
                    LlmRunnerSendReply::observed(LlmRunnerSendResponse::NotDelivered { reason });
                if Self::apply_inbox_queue_reply(
                    &mut state,
                    request["send_id"].as_str().unwrap_or_default(),
                    &reply,
                ) {
                    // Report the refusal only after cleanup commits. On a store
                    // error the inbox keeps following the same send instead of
                    // replacing the attempt while its queued request is still held.
                    self.persist_run_state(task_id, &state, true)
                        .map_err(|error| msg(error.to_string()))?;
                }
            }
        }
        Err(error)
    }

    fn apply_inbox_queue_reply(
        state: &mut LlmRunnerRunState,
        send_id: &str,
        reply: &LlmRunnerSendReply,
    ) -> bool {
        if let LlmRunnerSendResponse::Pending {
            submission_id: Some(submission_id),
            ..
        } = &reply.response
        {
            if state.inbox_queued_sends.contains_key(send_id)
                && state.inbox_queued_submissions.get(send_id) != Some(submission_id)
            {
                state
                    .inbox_queued_submissions
                    .insert(send_id.into(), submission_id.clone());
                return true;
            }
        } else if !matches!(
            reply.response,
            LlmRunnerSendResponse::Unknown | LlmRunnerSendResponse::Pending { .. }
        ) {
            let queued = state.inbox_queued_sends.remove(send_id);
            let submission = state.inbox_queued_submissions.remove(send_id);
            return queued.is_some() || submission.is_some();
        }
        false
    }

    /// Record an answer about an inbox send. The second half of `reply` is the
    /// answer's own bytes, which can prove which plan the runner applied; it is
    /// `{}` for an answer read later from the send's status.
    pub(super) async fn save_inbox_run_reply(
        &self,
        task: &ManagerTaskRecord,
        mut state: LlmRunnerRunState,
        route: (&Path, &str, Option<&subc_client_rs::ScopeSelector>),
        request: &Value,
        (reply, wire_reply): (&LlmRunnerSendReply, &[u8]),
        in_flight: bool,
    ) -> Result<(), LlmRunnerConsumerError> {
        let send_id = request["send_id"].as_str();
        let queue_changed =
            Self::apply_inbox_queue_reply(&mut state, send_id.unwrap_or_default(), reply);
        let admission_changed = if task.session_id.as_deref() == Some(route.1) {
            if let Some(send_id) = send_id {
                self.apply_inbox_admission(
                    &task.background_task_id,
                    &mut state,
                    route,
                    send_id,
                    request,
                    (reply, wire_reply),
                    in_flight,
                )
                .await
            } else {
                false
            }
        } else {
            false
        };
        let result = self
            .persist_run_state(
                &task.background_task_id,
                &state,
                queue_changed || admission_changed,
            )
            .and_then(|()| self.settle_run_state_steers(&state, task.session_id.as_deref()));
        if let Err(error) = result {
            if queue_changed || !admission_changed {
                return Err(msg(error.to_string()));
            }
            eprintln!("[{PREFRONTAL_MODULE_ID}] worker {}: could not record which run received inbox send {}: {error}",
                task.background_task_id, send_id.unwrap_or_default());
        }
        Ok(())
    }

    /// Record a run Broca admitted for an inbox send as that run's admitting
    /// send. A steer that joined the task's current run changes nothing.
    async fn apply_inbox_admission(
        &self,
        task_id: &str,
        state: &mut LlmRunnerRunState,
        route: (&Path, &str, Option<&subc_client_rs::ScopeSelector>),
        send_id: &str,
        request: &Value,
        (reply, wire_reply): (&LlmRunnerSendReply, &[u8]),
        in_flight: bool,
    ) -> bool {
        let (root, session, scope) = route;
        if !in_flight && reply.delivered.is_none() {
            return false;
        }
        if reply.delivered == Some(LlmRunnerDeliveredAs::Step) {
            self.consumer
                .note_inbox_step_receipt(root, session, send_id);
            // A joining steer did not initiate this run. The inbox owns its receipt,
            // so neither a provisional window nor request bytes belong in run state.
            let anchor = state.mason_send_anchors.remove(send_id);
            let request = state.send_requests.remove(send_id);
            return anchor.is_some() || request.is_some();
        }
        let (run_id, finished) = match &reply.response {
            LlmRunnerSendResponse::Active { run_id }
            | LlmRunnerSendResponse::Paused { run_id, .. } => (run_id.clone(), false),
            // A failed queued admission has no turn receipt, but its run owns
            // the routing error the worker's status reader must report. Keeping
            // that run does not claim the inbox message reached a model.
            LlmRunnerSendResponse::Finished { run_id, reason }
                if reply.delivered == Some(LlmRunnerDeliveredAs::Turn) || reason == "error" =>
            {
                (run_id.clone(), true)
            }
            _ => return false,
        };
        let recorded = RecordedSend {
            send_id: send_id.to_owned(),
            request: request.clone().into(),
            project_root: Some(root.to_owned()),
            scope: scope.map(RecordedScope::capture),
        };
        let initial_run = state.mason_initial_run_id.clone();
        let anchored = state.mason_run_anchors.contains_key(&run_id);
        if !in_flight {
            // A receipt identifies the run that got this send, not the run
            // that owns the session now. Keep the historical link for completion.
            state.adopt_mason_run_anchor(send_id, SendDelivery::Queue, &run_id);
            let changed = state.run_sends.get(&run_id) != Some(&recorded)
                || initial_run != state.mason_initial_run_id
                || anchored != state.mason_run_anchors.contains_key(&run_id);
            state.run_sends.insert(run_id, recorded);
            return changed;
        }
        let baseline = state.plan.as_ref().and_then(|plan| plan.baseline.clone());
        if let Some(plan) = state.refreshed_plan.clone() {
            if let Err(error) = self
                .record_plan_baseline(state, &plan, wire_reply, root, session, scope)
                .await
            {
                eprintln!("[{PREFRONTAL_MODULE_ID}] inbox send {send_id}: recording refreshed plan baseline for task {task_id}: {error}");
            }
        }
        // The send's window was frozen before I/O. Never replace it with the
        // current task window: the task may have been revived during the call.
        let request_changed = state.send_requests.get(send_id) != Some(&recorded);
        let run_count = state.run_sends.len();
        state.journal_run_send(root, session, recorded);
        // A turn receipt proves initiation even when run_started already made the
        // run current. A steer receipt must not reanchor an older, joined run.
        if reply.delivered == Some(LlmRunnerDeliveredAs::Turn) {
            state.adopt_mason_run_anchor(send_id, SendDelivery::Queue, &run_id);
        }
        if state.current_run_id() == Some(run_id.as_str()) || state.run_sends.contains_key(&run_id)
        {
            return request_changed
                || run_count != state.run_sends.len()
                || initial_run != state.mason_initial_run_id
                || anchored != state.mason_run_anchors.contains_key(&run_id)
                || baseline.as_ref()
                    != state.plan.as_ref().and_then(|plan| plan.baseline.as_ref());
        }
        if finished {
            state.record_finished_send(send_id, run_id);
        } else {
            state.record_active_reply(send_id, SendDelivery::Steer, run_id);
        }
        true
    }
}

#[cfg(test)]
mod owned_stall_tests {
    use super::*;

    #[tokio::test]
    async fn consumer_persists_real_steps_but_not_pending_admission_or_status_poll_time() {
        let dir = prefrontal_core_store::ScratchDir::new("owned-stall-consumer");
        let store = Arc::new(
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                "owned-stall-consumer",
                dir.join("store.db").to_string_lossy(),
            ))
            .unwrap(),
        );
        prefrontal_core_store::agent_details_fixtures::seed(&store).unwrap();
        let at = now_ms();
        let step = at - 60_000;
        let bytes=serde_json::to_vec(&json!({"result":{"state":"active","run_id":"run-working","step":{
            "step_id":4,"started_at_ms":step,"attempt":1,"attempt_started_at_ms":step,"last_content_at_ms":step
        }}})).unwrap();
        let core =
            super::super::broca_generation_tests::consumer(&bytes).with_worker_store(store.clone());
        let root = Path::new("/synthetic");
        core.resolve_send_evidence(
            root,
            "session-bg_broca",
            "pending-owner-prompt",
            &LlmRunnerSendResponse::Pending {
                submission_id: Some("queued-1".into()),
                send_awaits: None,
            },
        )
        .await;
        // A pending admission is not movement: the seeded task's old clock still
        // stands. With no run state read yet the run may be working, so the
        // queued message does not own the wait; the quiet rule does.
        assert_eq!(
            store
                .owned_task_stall("bg_broca", at)
                .unwrap()
                .unwrap()
                .reason,
            "no_movement"
        );
        core.resolve_send_evidence(
            root,
            "session-bg_broca",
            "pending-owner-prompt",
            &LlmRunnerSendResponse::NotDelivered {
                reason: "not_delivered".into(),
            },
        )
        .await;
        core.status_snapshot(root, "session-bg_broca", Some("run-working"))
            .await
            .unwrap();
        assert!(store.owned_task_stall("bg_broca", at).unwrap().is_none());
        core.status_snapshot_in(root, "session-bg_broca", Some("run-working"), None)
            .await
            .unwrap();
        assert!(store
            .owned_task_stall("bg_broca", step + 15 * 60_000)
            .unwrap()
            .is_some());
    }
}
