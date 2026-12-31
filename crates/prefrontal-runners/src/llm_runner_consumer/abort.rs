use super::*;
use cortexkit_role_llm_runner::errors::EXPIRED;

/// What to stop for one send, as the runner reported it: a submission still queued
/// (`Pending`, by the runner's submission ID), a run it started (`Started`, by run ID),
/// or nothing left to stop. It comes from the runner's reply to the send or from a
/// `session.send_status` read, never from an ID prefrontal derives itself.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SendStopTarget {
    Pending(String),
    Started(String),
    Finished(String),
    DeliveredWithoutRun,
    Settled,
}

impl SendStopTarget {
    pub fn from_response(response: LlmRunnerSendResponse) -> Option<Self> {
        match response {
            LlmRunnerSendResponse::Pending {
                submission_id: Some(submission_id),
                ..
            } if !submission_id.is_empty() => Some(Self::Pending(submission_id)),
            LlmRunnerSendResponse::Active { run_id }
            | LlmRunnerSendResponse::Paused { run_id, .. } => Some(Self::Started(run_id)),
            LlmRunnerSendResponse::Finished { run_id, .. } => Some(Self::Finished(run_id)),
            LlmRunnerSendResponse::NotDelivered { .. } => Some(Self::Settled),
            LlmRunnerSendResponse::DeliveredStepWithoutRun => Some(Self::DeliveredWithoutRun),
            _ => None,
        }
    }
}

impl LlmRunnerConsumer {
    pub async fn retract(
        &self,
        project_root: &Path,
        session: &str,
        submission_id: &str,
        send_id: Option<&str>,
    ) -> Result<LlmRunnerRetractOutcome, LlmRunnerConsumerError> {
        self.retract_in(project_root, session, submission_id, send_id, None)
            .await
    }

    pub async fn retract_in(
        &self,
        project_root: &Path,
        session: &str,
        submission_id: &str,
        send_id: Option<&str>,
        scope: Option<&subc_client_rs::ScopeSelector>,
    ) -> Result<LlmRunnerRetractOutcome, LlmRunnerConsumerError> {
        let response = self
            .call_typed_in::<Value>(
                project_root,
                session,
                scope,
                OP_SESSION_RETRACT,
                json!({ "submission_id": submission_id }),
            )
            .await;
        let outcome = match response {
            Err(error) if expired(&error) => LlmRunnerRetractOutcome::Expired,
            Err(error) => {
                if let LlmRunnerConsumerError::Module { code, detail, .. } = &error {
                    log_scope_owner_mismatch(OP_SESSION_RETRACT, code, detail.as_ref());
                }
                return Err(error);
            }
            Ok(result) => match result.as_str().or_else(|| result["state"].as_str()) {
                Some("retracted") => LlmRunnerRetractOutcome::Retracted,
                Some("already_started") => LlmRunnerRetractOutcome::AlreadyStarted,
                Some("not_pending") => LlmRunnerRetractOutcome::NotPending,
                _ => {
                    return Err(msg(format!(
                        "session.retract returned unknown outcome {result}"
                    )))
                }
            },
        };
        if matches!(
            outcome,
            LlmRunnerRetractOutcome::Retracted | LlmRunnerRetractOutcome::Expired
        ) {
            if let Some(send_id) = send_id {
                self.clear_owned_send_receipt(session, send_id);
            }
        }
        Ok(outcome)
    }

    pub(super) async fn cancel_with_params(
        &self,
        project_root: &Path,
        session: &str,
        params: Value,
    ) -> Result<LlmRunnerCancelOutcome, LlmRunnerConsumerError> {
        self.cancel_with_params_in(project_root, session, params, None)
            .await
    }

    pub async fn cancel_in(
        &self,
        root: &Path,
        session: &str,
        run_id: &str,
        scope: Option<&subc_client_rs::ScopeSelector>,
    ) -> Result<LlmRunnerCancelOutcome, LlmRunnerConsumerError> {
        self.cancel_with_params_in(root, session, json!({"run_id": run_id}), scope)
            .await
    }

    async fn cancel_with_params_in(
        &self,
        project_root: &Path,
        session: &str,
        params: Value,
        scope: Option<&subc_client_rs::ScopeSelector>,
    ) -> Result<LlmRunnerCancelOutcome, LlmRunnerConsumerError> {
        let run_id = params["run_id"].as_str().unwrap_or_default();
        let reply = self
            .call_typed_in::<Value>(project_root, session, scope, OP_RUN_CANCEL, params.clone())
            .await;
        if let Err(LlmRunnerConsumerError::Module { code, detail, .. }) = &reply {
            log_scope_owner_mismatch(OP_RUN_CANCEL, code, detail.as_ref());
        }
        match reply {
            Ok(result) => match parse_cancel_reply(&result)? {
                CancelReply::Ack => {
                    self.remember_cancelled_run(session, run_id);
                    Ok(LlmRunnerCancelOutcome::Stopped)
                }
                CancelReply::NotActive => {
                    self.confirm_cancel_target_ended_in(project_root, session, run_id, scope)
                        .await
                }
            },
            Err(error) if expired(&error) => {
                Ok(LlmRunnerCancelOutcome::AlreadyEnded { state: None })
            }
            Err(error) => Err(error),
        }
    }

    /// After a declined cancel, read that run's own status. A finished run or an
    /// expired session means there is no run left to stop.
    pub async fn confirm_cancel_target_ended(
        &self,
        project_root: &Path,
        session: &str,
        run_id: &str,
    ) -> Result<LlmRunnerCancelOutcome, LlmRunnerConsumerError> {
        self.confirm_cancel_target_ended_in(project_root, session, run_id, None)
            .await
    }

    async fn confirm_cancel_target_ended_in(
        &self,
        project_root: &Path,
        session: &str,
        run_id: &str,
        scope: Option<&subc_client_rs::ScopeSelector>,
    ) -> Result<LlmRunnerCancelOutcome, LlmRunnerConsumerError> {
        let status = match crate::bus::broca_run_events::read_as(
            "cancel_confirm",
            self.status_snapshot_in(project_root, session, Some(run_id), scope),
        )
        .await
        {
            Ok(status) => status,
            Err(error) if expired(&error) => {
                return Ok(LlmRunnerCancelOutcome::AlreadyEnded { state: None })
            }
            Err(error) => return Err(error),
        };
        Ok(if run_state_has_ended(status.state) {
            LlmRunnerCancelOutcome::AlreadyEnded {
                state: status.state,
            }
        } else {
            LlmRunnerCancelOutcome::Missed {
                state: status.state,
            }
        })
    }

    /// Observe a send after its dispatcher can no longer admit it. Only then
    /// does `unknown_send` prove that there is no submission or run to stop.
    pub async fn read_settled_send_stop_target(
        &self,
        root: &Path,
        session: &str,
        scope: Option<&RecordedScope>,
        send_id: &str,
    ) -> Result<Option<SendStopTarget>, LlmRunnerConsumerError> {
        match self
            .read_send_status_once(root, session, scope, send_id)
            .await
        {
            Ok(Some(LlmRunnerSendFollow::Reply(reply))) => {
                Ok(SendStopTarget::from_response(reply.response))
            }
            Ok(Some(LlmRunnerSendFollow::UnknownSend)) => {
                self.clear_owned_send_receipt(session, send_id);
                Ok(Some(SendStopTarget::Settled))
            }
            Err(LlmRunnerConsumerError::Module { code, .. })
                if super::refusal_rule::send_retracted(&code) =>
            {
                self.clear_owned_send_receipt(session, send_id);
                Ok(Some(SendStopTarget::Settled))
            }
            Ok(_) => Ok(None),
            Err(error) => Err(error),
        }
    }
}

/// The Broca calls an abort makes. The effect executor goes through the live consumer; tests
/// substitute scripted answers so the abort's handling of each answer can be pinned.
pub trait AbortWire: Sync {
    /// One request on the session's route, returning the raw reply envelope.
    fn call(
        &self,
        method: &str,
        params: Value,
    ) -> impl std::future::Future<Output = Result<Vec<u8>, CallError>> + Send;
    /// One run's own `run.status`.
    fn run_status(
        &self,
        run_id: &str,
    ) -> impl std::future::Future<Output = Result<LlmRunnerStatusSnapshot, LlmRunnerConsumerError>> + Send;

    fn retract(
        &self,
        submission_id: &str,
        _send_id: Option<&str>,
    ) -> impl std::future::Future<Output = Result<Vec<u8>, CallError>> + Send {
        self.call(OP_SESSION_RETRACT, json!({"submission_id": submission_id}))
    }

    fn follow(
        &self,
        send_id: &str,
        _send: Option<&RecordedSend>,
    ) -> impl std::future::Future<Output = Result<Option<SendStopTarget>, LlmRunnerConsumerError>> + Send
    {
        async move {
            let method = cortexkit_role_llm_runner::ops::SESSION_SEND_STATUS;
            match self.call(method, json!({"send_id": send_id})).await {
                Ok(bytes) => parse_envelope(method, &bytes).map(SendStopTarget::from_response),
                Err(CallError::Module(body)) if body.code == "unknown_send" => {
                    Ok(Some(SendStopTarget::Settled))
                }
                Err(error) => Err(mapped_read_call_error(method, error)),
            }
        }
    }
}

pub struct ConsumerAbortWire<'a> {
    pub consumer: &'a LlmRunnerConsumer,
    pub project_root: &'a Path,
    pub session: &'a str,
    /// A person ended this worker, so its runs' cancels say so.
    pub person_stopped: bool,
}

impl AbortWire for ConsumerAbortWire<'_> {
    async fn retract(
        &self,
        submission_id: &str,
        send_id: Option<&str>,
    ) -> Result<Vec<u8>, CallError> {
        let result = self
            .call(OP_SESSION_RETRACT, json!({"submission_id": submission_id}))
            .await;
        self.consumer
            .remember_retract_reply(self.session, send_id, &result);
        result
    }
    async fn follow(
        &self,
        send_id: &str,
        send: Option<&RecordedSend>,
    ) -> Result<Option<SendStopTarget>, LlmRunnerConsumerError> {
        let root = send
            .and_then(|send| send.project_root.as_deref())
            .unwrap_or(self.project_root);
        crate::bus::broca_run_events::read_as(
            "send_abort",
            self.consumer.read_settled_send_stop_target(
                root,
                self.session,
                send.and_then(|send| send.scope.as_ref()),
                send_id,
            ),
        )
        .await
    }
    async fn call(&self, method: &str, mut params: Value) -> Result<Vec<u8>, CallError> {
        if self.person_stopped && method == OP_RUN_CANCEL {
            params["reason"] = json!(PERSON_STOPPED);
        }
        let result = self
            .consumer
            .raw_call(self.project_root, self.session, method, params.clone())
            .await;
        self.consumer
            .remember_abort_reply(self.session, method, &params, &result);
        result
    }

    async fn run_status(
        &self,
        run_id: &str,
    ) -> Result<LlmRunnerStatusSnapshot, LlmRunnerConsumerError> {
        crate::bus::broca_run_events::read_as(
            "send_abort",
            self.consumer
                .status_snapshot(self.project_root, self.session, Some(run_id)),
        )
        .await
    }
}

/// Stop every run a worker session may have going: retract queued submissions, then cancel
/// each run that may have started. A send whose admission the runner hasn't settled yet
/// stays recorded as still to stop, so the later pass that retries recorded stops can find
/// and cancel a run the runner admitted after this first look.
pub async fn abort_session_on<W: AbortWire>(
    wire: &W,
    _project_root: &Path,
    session: &str,
    state: &LlmRunnerRunState,
) -> Result<(DispatchOutcome, Option<i64>), crate::effect_dispatch::DispatchError> {
    abort_session_checkpointed(wire, session, state.clone(), |_| Ok(())).await
}

pub(super) async fn abort_session_checkpointed<W: AbortWire>(
    wire: &W,
    session: &str,
    mut state: LlmRunnerRunState,
    save: impl Fn(&LlmRunnerRunState) -> Result<(), crate::effect_dispatch::DispatchError>,
) -> Result<(DispatchOutcome, Option<i64>), crate::effect_dispatch::DispatchError> {
    state.prune_refused_admissions();
    if let Some(detail) = state.wal_newer_writer.as_ref() {
        return Ok(wal_newer_writer_outcome("wal_newer_writer", Some(detail)).unwrap());
    }
    // Retract queued submissions before canceling the active run so no queued
    // submission can start after the task has been terminalized. The retract call uses
    // submission_id; send_id is only carried to diagnose which queued item was retracted.
    let mut send_ids = state.queued_send_ids.clone();
    send_ids.extend(state.inbox_queued_sends.keys().cloned());
    // A queue poll can remove an item once it owns a run. That does not discharge
    // an abort which already checkpointed the item before sending its stop.
    for (id, target) in &state.abort_send_targets {
        if matches!(
            target,
            SendStopTarget::Pending(_) | SendStopTarget::Started(_)
        ) && !send_ids.contains(id)
        {
            send_ids.push(id.clone());
        }
    }
    let queued_retracts = send_ids.iter().map(|id| (Some(id.as_str()), None));
    // Older records can contain receipt IDs without a known send association.
    // These are valid retract targets, but not evidence about any particular send.
    let legacy = state
        .queued_submission_ids
        .iter()
        .filter(|submission| {
            !submission.is_empty() && !state.send_submissions.values().any(|id| id == *submission)
        })
        .map(|submission| (None, Some(SendStopTarget::Pending(submission.clone()))))
        .collect::<Vec<_>>();
    let mut candidate_run_ids = BTreeSet::new();
    // Cancels and retracts Broca declined without proof the target ended. Each one
    // may leave a run going after the task is terminal, so the abort reports them.
    let mut misses: Vec<String> = Vec::new();
    let mut unresolved = false;
    let mut read_refused = false;
    for (send_id, legacy_target) in legacy.into_iter().chain(queued_retracts.rev()) {
        let recorded = send_id
            .and_then(|id| {
                state
                    .inbox_queued_sends
                    .get(id)
                    .or_else(|| state.send_by_id(id))
            })
            .cloned();
        let target = match send_id {
            None => legacy_target,
            Some(id) => state.abort_send_targets.get(id).cloned().or_else(|| {
                state
                    .send_submissions
                    .get(id)
                    .or_else(|| state.inbox_queued_submissions.get(id))
                    .filter(|submission| !submission.is_empty())
                    .map(|submission| SendStopTarget::Pending(submission.clone()))
            }),
        };
        let target = match (send_id, target) {
            (Some(id), None) => match wire.follow(id, recorded.as_ref()).await {
                Ok(target) => {
                    if let Some(target) = target.as_ref() {
                        state.abort_send_targets.insert(id.into(), target.clone());
                        save(&state)?;
                    }
                    target
                }
                Err(error) => {
                    if let Some(outcome) = status_terminal(&error) {
                        return Ok(outcome);
                    }
                    if matches!(error, LlmRunnerConsumerError::Module { .. }) {
                        read_refused = true;
                        misses.push(status_refused(id, &error));
                    }
                    None
                }
            },
            (_, target) => target,
        };
        let submission_id = match target {
            Some(SendStopTarget::Pending(id)) => id,
            Some(SendStopTarget::Started(run)) => {
                candidate_run_ids.insert(run);
                continue;
            }
            Some(
                SendStopTarget::Finished(_)
                | SendStopTarget::DeliveredWithoutRun
                | SendStopTarget::Settled,
            ) => continue,
            None => {
                unresolved = true;
                continue;
            }
        };
        // Whether the submission may have become a run that now needs cancelling.
        let may_have_started = match wire.retract(&submission_id, send_id).await {
            Ok(bytes) => {
                let outcome: LlmRunnerRetractOutcome = parse_envelope(OP_SESSION_RETRACT, &bytes)
                    .map_err(|error| {
                    crate::effect_dispatch::DispatchError::Executor(error.to_string())
                })?;
                // `not_pending` means Broca holds no such queued submission: it
                // was admitted straight into a run, already ran, or never arrived.
                // The cancel below tells those apart by the run's own status.
                outcome != LlmRunnerRetractOutcome::Retracted
            }
            Err(CallError::NotSent(_) | CallError::StaleRouteHandle(_)) => {
                return Ok((DispatchOutcome::NotSent, None))
            }
            Err(CallError::OutcomeUnknown(_) | CallError::RouteDead(_)) => {
                return Ok((DispatchOutcome::OutcomeUnknown, None))
            }
            // A capability refusal is final: the request never reached the runner.
            Err(
                err @ (CallError::CapabilityUnprovided { .. }
                | CallError::CapabilityAmbiguous { .. }
                | CallError::InvalidCapabilityIdentifier { .. }
                | CallError::DaemonTooOld { .. }),
            ) => Err(crate::effect_dispatch::DispatchError::Executor(format!(
                "capability_refused: {err}"
            )))?,
            Err(CallError::Module(body)) => {
                if body.code == EXPIRED {
                    return Ok(expired_abort());
                }
                if let Some(outcome) = wal_newer_writer_outcome(&body.code, body.detail.as_ref()) {
                    return Ok(outcome);
                }
                if body.code == "scope_owner_mismatch" {
                    return Ok(scope_owner_mismatch_abort_outcome(
                        OP_SESSION_RETRACT,
                        &body,
                    ));
                }
                return Err(crate::effect_dispatch::DispatchError::Executor(format!(
                    "Broca session.retract handler error {}: {}",
                    body.code, body.message
                )));
            }
            Err(CallError::SubscriptionBackpressure(_)) => {
                return Ok((DispatchOutcome::NotSent, None))
            }
        };
        if may_have_started {
            if let Some(send_id) = send_id {
                let response = wire.follow(send_id, recorded.as_ref()).await;
                match response {
                    Ok(Some(target)) => {
                        match &target {
                            SendStopTarget::Started(run) => {
                                candidate_run_ids.insert(run.clone());
                            }
                            SendStopTarget::Pending(_) => {
                                unresolved = true;
                            }
                            SendStopTarget::Finished(_)
                            | SendStopTarget::DeliveredWithoutRun
                            | SendStopTarget::Settled => {}
                        }
                        state.abort_send_targets.insert(send_id.into(), target);
                        save(&state)?;
                    }
                    Err(error @ LlmRunnerConsumerError::Module { .. }) => {
                        if let Some(outcome) = status_terminal(&error) {
                            return Ok(outcome);
                        }
                        read_refused = true;
                        misses.push(status_refused(send_id, &error));
                    }
                    _ => {
                        unresolved = true;
                    }
                }
            } else {
                unresolved = true;
                misses.push(format!(
                    "submission {submission_id} has no recorded send to follow"
                ));
            }
        } else if let Some(send_id) = send_id {
            state
                .abort_send_targets
                .insert(send_id.into(), SendStopTarget::Settled);
            save(&state)?;
        } else {
            state
                .queued_submission_ids
                .retain(|id| id != &submission_id);
            save(&state)?;
        }
    }
    if let Some(run_id) = state.active_run_id.clone() {
        candidate_run_ids.insert(run_id);
    }
    for run_id in candidate_run_ids {
        // True when the runner declined the cancel without proof the run
        // ended, so the run's own status has to settle it.
        let needs_confirmation = match wire.call(OP_RUN_CANCEL, json!({ "run_id": run_id })).await {
            Ok(bytes) => {
                let reply = parse_envelope::<Value>(OP_RUN_CANCEL, &bytes)
                    .and_then(|result| parse_cancel_reply(&result))
                    .map_err(|error| {
                        crate::effect_dispatch::DispatchError::Executor(error.to_string())
                    })?;
                reply == CancelReply::NotActive
            }
            Err(CallError::NotSent(_) | CallError::StaleRouteHandle(_)) => {
                return Ok((DispatchOutcome::NotSent, None))
            }
            Err(CallError::OutcomeUnknown(_) | CallError::RouteDead(_)) => {
                return Ok((DispatchOutcome::OutcomeUnknown, None))
            }
            // A capability refusal is final: the request never reached the runner.
            Err(
                err @ (CallError::CapabilityUnprovided { .. }
                | CallError::CapabilityAmbiguous { .. }
                | CallError::InvalidCapabilityIdentifier { .. }
                | CallError::DaemonTooOld { .. }),
            ) => Err(crate::effect_dispatch::DispatchError::Executor(format!(
                "capability_refused: {err}"
            )))?,
            Err(CallError::Module(body)) => {
                if body.code == EXPIRED {
                    return Ok(expired_abort());
                }
                if let Some(outcome) = wal_newer_writer_outcome(&body.code, body.detail.as_ref()) {
                    return Ok(outcome);
                }
                if body.code == "scope_owner_mismatch" {
                    return Ok(scope_owner_mismatch_abort_outcome(OP_RUN_CANCEL, &body));
                }
                return Err(crate::effect_dispatch::DispatchError::Executor(format!(
                    "Broca run.cancel handler error {}: {}",
                    body.code, body.message
                )));
            }
            Err(CallError::SubscriptionBackpressure(_)) => {
                return Ok((DispatchOutcome::NotSent, None))
            }
        };
        let mut settled = true;
        if needs_confirmation {
            match wire.run_status(&run_id).await {
                Ok(status) if run_state_has_ended(status.state) => {}
                Err(error) if expired(&error) => return Ok(expired_abort()),
                Ok(status) => { settled = false; misses.push(format!(
                    "run.cancel for {run_id} was declined and its run.status is {:?}, not a finished run",
                    status.state
                )); }
                Err(LlmRunnerConsumerError::Module { code, detail, .. }) if code == "wal_newer_writer" => {
                    return Ok(wal_newer_writer_outcome(&code, detail.as_ref()).unwrap());
                }
                // No answer came back, so nothing is known about the run: that is
                // an executor failure the dispatcher reconciles, not a miss.
                Err(error) => {
                    return Err(crate::effect_dispatch::DispatchError::Executor(
                        format!(
                            "run.cancel for {run_id} was declined and its run.status could not be read: {error}"
                        ),
                    ))
                }
            }
        }
        if settled {
            let mut changed = false;
            for target in state.abort_send_targets.values_mut() {
                if matches!(target, SendStopTarget::Started(id) if *id == run_id) {
                    *target = SendStopTarget::Settled;
                    changed = true;
                }
            }
            if changed {
                save(&state)?;
            }
        }
    }
    // A miss is an answered request: Broca replied, and the reply says the run was
    // not stopped. The abort settles with the misses in its result and logged by
    // name. An executor error would instead read as a transport failure, marking
    // the provider disconnected and handing the abort to the reconcile loop.
    if !misses.is_empty() {
        eprintln!(
            "[{PREFRONTAL_MODULE_ID}] WARN: Broca abort for session {session} did not stop every run: {}",
            misses.join("; ")
        );
    }
    // A refused read cannot confirm cancellation. Settle the abort as a failure,
    // rather than scheduling the same refused observation on every reconcile pass.
    if read_refused {
        return Ok((
            DispatchOutcome::Terminal {
                error_code: Some("cancel_unconfirmed".into()),
                error_json: Some(
                    json!({"send_ids": state.queued_send_ids, "misses": misses}).to_string(),
                ),
            },
            None,
        ));
    }
    if unresolved {
        return Ok((
            DispatchOutcome::Deferred {
                retry_at: now_ms() + 1_000,
            },
            None,
        ));
    }
    Ok((
        DispatchOutcome::Result {
            result_json: if misses.is_empty() {
                json!({})
            } else {
                json!({ "misses": misses })
            }
            .to_string(),
        },
        None,
    ))
}

fn expired(error: &LlmRunnerConsumerError) -> bool {
    matches!(error, LlmRunnerConsumerError::Module { code, .. } if code == EXPIRED)
}

fn expired_abort() -> (DispatchOutcome, Option<i64>) {
    (
        DispatchOutcome::Result {
            result_json: "{}".into(),
        },
        None,
    )
}

fn status_terminal(error: &LlmRunnerConsumerError) -> Option<(DispatchOutcome, Option<i64>)> {
    let LlmRunnerConsumerError::Module {
        method,
        code,
        message,
        detail,
    } = error
    else {
        return None;
    };
    if code == "scope_owner_mismatch" {
        return Some((
            DispatchOutcome::Terminal {
                error_code: Some(code.clone()),
                error_json: Some(
                    json!({"method":method,"message":message,"detail":detail}).to_string(),
                ),
            },
            None,
        ));
    }
    wal_newer_writer_outcome(code, detail.as_ref())
}

fn status_refused(send_id: &str, error: &LlmRunnerConsumerError) -> String {
    format!("send {send_id} status read refused: {error}")
}

/// The `reason` of a `run.cancel` that a person asked for. The runner passes it to the
/// tools, which then close the approval cards of the stopped run.
pub const PERSON_STOPPED: &str = "person_stopped";

pub fn safe_stop_params(run_id: &str, supports_boundary: bool, person_stopped: bool) -> Value {
    let mut params = json!({"run_id": run_id});
    if supports_boundary {
        params["at"] = json!("step_boundary");
    }
    if person_stopped {
        params["reason"] = json!(PERSON_STOPPED);
    }
    params
}
