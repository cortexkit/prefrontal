//! Settle a Broca Mason's first send when core never learned its outcome.
//!
//! A Mason takes no input until Broca confirms that its session loaded the fetch plan
//! (the plan baseline), and the first send is the one that carries the plan. When that
//! `session.send` call ends without a reply (it hit its deadline, the channel dropped,
//! or Broca failed before answering), the task runs with no baseline, and the worker
//! liveness sweep fails it five minutes after launch. This probe settles the send well
//! before then by asking Broca with `send.status`, by the send's id, whether it arrived:
//!
//! - Broca received it: the reply is recorded, and `session.baseline` supplies the plan
//!   confirmation.
//! - `unknown_send` (Broca holds no record of the id), and no earlier reply ever
//!   placed the send: the recorded request is sent again once, byte for byte and
//!   under the same send id, so if the original arrives late Broca recognises the id
//!   instead of running the brief twice. If a later probe still finds no record of
//!   the id, the send cannot reach Broca, and the launch fails at once with a reason
//!   that says so. A send an earlier reply placed is never repeated.
//! - No usable answer (send.status unreachable or failing): nothing is resent. The
//!   answer is kept so the five-minute failure can name it.
//! - `not_delivered`: the terminal send id is never reused. If the credential vault
//!   wait expired, the original prompt and plan can be sent again under a fresh id. If
//!   the model catalog was withdrawn, they wait for it and then do the same.
//!   Other reasons fail the launch immediately.
//!
//! Every answer is kept in [`FirstSendProbe`] on the run state.
//!
//! Older transient-refusal retries could admit the first send without retaining its
//! plan record. The saved initial run ID proves admission; together with the recorded
//! request containing the plan, it lets this probe validate `session.baseline` and
//! backfill that record, even hours later.
//! Without both admission evidence and a matching baseline, input stays refused.

use super::*;

/// A transient refusal rolls back the attempted admission's plan record. Replaying
/// its request must restore that record before I/O, including when the reply is lost.
pub(super) fn restore_recorded_plan(
    state: &mut LlmRunnerRunState,
    send_id: &str,
    request: &Value,
) -> Result<(), LlmRunnerConsumerError> {
    if state.plan.is_none() {
        if let Some(plan) = request.get("plan").filter(|plan| plan.is_object()) {
            state.plan = Some(
                crate::fetch_plan::admission::PlanRecord::from_plan(plan, send_id).map_err(msg)?,
            );
        }
    }
    Ok(())
}

/// What core learned by asking Broca about a Mason's unconfirmed first send.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct FirstSendProbe {
    /// The first send's id, as it went on the wire.
    pub send_id: String,
    /// How many times core asked Broca about it.
    pub probes: u32,
    /// What the latest probe found, worded to follow "send.status".
    pub last_answer: String,
    /// When core sent the request again under the same send id, if it did.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resent_at: Option<i64>,
    /// How the resend went (its reply, its failure, or why it was not made), worded
    /// to follow "resend under the same send id".
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resend_result: Option<String>,
}

/// A first send stored by the runner but not yet started. Once the runner no
/// longer reports that wait, its duration is excluded from the five minutes
/// the worker has to confirm its launch plan.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FirstSendRunnerWait {
    send_id: String,
    pub wait: Option<RunnerSendWait>,
    pub paused_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    vault_backoff_since_ms: Option<i64>,
}

impl LlmRunnerRunState {
    pub fn first_send_runner_wait(&self) -> Option<&FirstSendRunnerWait> {
        self.first_send_runner_wait.as_ref().filter(|wait| {
            self.plan
                .as_ref()
                .is_some_and(|plan| plan.send_id == wait.send_id)
        })
    }

    pub fn first_send_runner_wait_for_effect(
        &self,
        effect_id: &str,
    ) -> Option<&FirstSendRunnerWait> {
        self.first_send_runner_wait()
            .filter(|wait| self.effect_for_admission(&wait.send_id) == effect_id)
    }

    pub(super) fn first_send_wait_for_send(&self, send_id: &str) -> Option<&RunnerSendWait> {
        self.first_send_runner_wait()
            .filter(|wait| wait.send_id == send_id)?
            .wait
            .as_ref()
    }

    pub(super) fn observe_first_send_wait(
        &mut self,
        send_id: &str,
        wait: Option<&RunnerSendWait>,
        now: i64,
    ) {
        if !self
            .plan
            .as_ref()
            .is_some_and(|plan| plan.send_id == send_id)
        {
            return;
        }
        if self.first_send_runner_wait().is_none() {
            if wait.is_none() {
                return;
            }
            self.first_send_runner_wait = Some(FirstSendRunnerWait {
                send_id: send_id.to_owned(),
                wait: None,
                paused_ms: 0,
                vault_backoff_since_ms: None,
            });
        }
        let current = self
            .first_send_runner_wait
            .as_mut()
            .expect("wait for this send");
        if let (Some(previous), None) = (&current.wait, wait) {
            current.paused_ms = current.paused_ms.saturating_add(
                now.min(previous.expires_at_ms())
                    .saturating_sub(previous.since_ms)
                    .max(0),
            );
        }
        current.wait = wait.cloned();
    }

    pub(super) fn pause_first_send_for_vault_retry(&mut self, send_id: &str, now: i64) {
        if !self
            .plan
            .as_ref()
            .is_some_and(|plan| plan.send_id == send_id && plan.baseline.is_none())
        {
            return;
        }
        self.observe_first_send_wait(send_id, None, now);
        let clock = self
            .first_send_runner_wait
            .get_or_insert_with(|| FirstSendRunnerWait {
                send_id: send_id.into(),
                wait: None,
                paused_ms: 0,
                vault_backoff_since_ms: None,
            });
        clock.vault_backoff_since_ms.get_or_insert(now);
    }

    pub(super) fn resume_first_send_vault_retry(&mut self, send_id: &str, now: i64) {
        let (Some(plan), Some(clock)) = (&mut self.plan, &mut self.first_send_runner_wait) else {
            return;
        };
        if plan.baseline.is_some() || plan.send_id != clock.send_id {
            return;
        }
        if let Some(since) = clock.vault_backoff_since_ms.take() {
            clock.paused_ms = clock
                .paused_ms
                .saturating_add(now.saturating_sub(since).max(0));
            plan.send_id = send_id.to_owned();
            clock.send_id = send_id.to_owned();
        }
    }
}

/// What one probe of a Mason's first send concluded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FirstSendProbeOutcome {
    /// The task has no unconfirmed planned first send to settle.
    NotApplicable,
    /// The plan baseline is now recorded.
    Confirmed,
    /// Not settled yet; the next probe asks again.
    Waiting,
    /// No runner answered the read; a launch deadline cannot mature on this evidence.
    RunnerUnavailable,
    /// Broca still has no record of the send id after core resent it under that id:
    /// the send cannot reach Broca, and the launch should fail now.
    NeverReachedBroca,
    /// The launch cannot succeed; this is the reason to fail it with.
    Failed(String),
}

/// Whether `task` is a running Broca Mason whose planned first send has not yet
/// confirmed a loaded plan.
pub fn first_send_unconfirmed(task: &ManagerTaskRecord) -> bool {
    let state = parse_run_state(task);
    task.task_state.as_deref() == Some("running")
        && task.session_id.as_deref().is_some_and(|id| !id.is_empty())
        && (state.plan.is_some() || admitted_first_send_without_plan(&state).is_some())
        && mason_plan_wake_refusal(task, None).is_some()
}

/// Older retries could admit the plan-bearing request but lose its plan record.
/// The saved initial run ID proves admission; a prepared request alone does not.
fn admitted_first_send_without_plan(state: &LlmRunnerRunState) -> Option<&RecordedSend> {
    if state.plan.is_some() || state.mason_initial_run_id.as_deref()?.is_empty() {
        return None;
    }
    let send = state.send_by_id(state.mason_initial_send_id.as_deref()?)?;
    (SendDelivery::of_request(&send.request) != SendDelivery::Steer
        && send.request.get("plan").is_some_and(Value::is_object))
    .then_some(send)
}

/// The reason a Mason's launch fails with when its first send never confirmed a
/// loaded plan. It names what core knows about that send: how its `session.send`
/// call failed (from the task's recorded initial-prompt failures), what Broca's
/// `send.status` answered and whether the send was repeated, then `closing`.
pub fn unconfirmed_first_send_reason(task: &ManagerTaskRecord, closing: &str) -> String {
    let state = parse_run_state(task);
    let mut parts = vec![first_send_failure_summary(task)];
    match state.first_send_probe.as_ref() {
        Some(probe) => {
            let checks = if probe.probes == 1 { "check" } else { "checks" };
            parts.push(format!(
                "send.status {} ({} {checks})",
                probe.last_answer, probe.probes
            ));
            if let Some(result) = &probe.resend_result {
                parts.push(format!("resend under the same send id {result}"));
            }
        }
        None => parts.push("send.status was not consulted".into()),
    }
    parts.push(closing.into());
    format!("plan_baseline_unconfirmed: {}", parts.join("; "))
}

/// How the first `session.send` call went, from the initial-prompt failures the
/// task's progress records (keyed by failure code).
fn first_send_failure_summary(task: &ManagerTaskRecord) -> String {
    let progress = task
        .progress_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .unwrap_or(Value::Null);
    let Some(failures) = progress["initialPromptSendFailures"].as_object() else {
        return "the first send's reply never confirmed the plan".into();
    };
    let message = |entry: &Value| entry["message"].as_str().unwrap_or_default().to_owned();
    if let Some((_, entry)) = failures
        .iter()
        .find(|(code, _)| code.starts_with("outcome_unknown"))
    {
        return format!(
            "the first send's outcome stayed unknown ({})",
            message(entry)
        );
    }
    if failures.is_empty() {
        return "the first send's reply never confirmed the plan".into();
    }
    let listed = failures
        .iter()
        .map(|(code, entry)| format!("{code}: {}", message(entry)))
        .collect::<Vec<_>>()
        .join(", ");
    format!("the first send recorded failures ({listed})")
}

/// A short description of the state Broca reported a send in.
fn describe_reply(response: &LlmRunnerSendResponse) -> String {
    match response {
        LlmRunnerSendResponse::Active { run_id } => format!("active in run {run_id}"),
        LlmRunnerSendResponse::Paused { run_id, .. } => format!("paused in run {run_id}"),
        LlmRunnerSendResponse::Finished { run_id, .. } => format!("finished in run {run_id}"),
        LlmRunnerSendResponse::Pending { submission_id, .. } => match submission_id {
            Some(id) => format!("queued as {id}"),
            None => "queued without a submission id".to_owned(),
        },
        LlmRunnerSendResponse::NotDelivered { reason } => format!("not delivered ({reason})"),
        LlmRunnerSendResponse::DeliveredStepWithoutRun => "delivered without an exposed run".into(),
        LlmRunnerSendResponse::Unknown => "delivery unknown".into(),
    }
}

impl LlmRunnerEffectExecutor {
    fn hold_first_send_non_delivery(
        &self,
        task: &ManagerTaskRecord,
        recorded: &RecordedSend,
        state: &mut LlmRunnerRunState,
        reply: &LlmRunnerSendReply,
        now: i64,
    ) -> Result<bool, String> {
        let effect_id = state.effect_for_admission(&recorded.send_id).to_owned();
        let session = task.session_id.as_deref().unwrap_or_default();
        if self
            .settle_catalog_reply(task, session, &effect_id, recorded, state, reply)
            .map_err(|error| error.to_string())?
            .is_some()
        {
            return Ok(true);
        }
        if reply.vault_expired_run().is_none() {
            return Ok(false);
        }
        let initial = format!("initial-prompt-{}", task.background_task_id);
        for effect in [format!("{initial}-replan"), initial] {
            if self
                .hold_vault_non_delivery(
                    task,
                    task.session_id.as_deref().unwrap_or_default(),
                    &effect,
                    recorded,
                    state,
                    reply,
                    now,
                )
                .map_err(|error| error.to_string())?
                .is_some()
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Ask Broca once about task `task_id`'s unconfirmed planned first send and act on
    /// the answer (see the module documentation). Holds the task's run-state lock, as
    /// every send does, so it never races the launch's own dispatch, a reconcile redrive
    /// of the same send, or the five-minute failure. The probe's findings are written to
    /// the run state whatever it concludes.
    pub async fn probe_unconfirmed_first_send(
        &self,
        task_id: &str,
        now: i64,
    ) -> Result<FirstSendProbeOutcome, String> {
        let lock = self.run_state_lock(task_id).await;
        let _guard = lock.lock().await;
        let Some(task) = self.store.get_task(task_id).map_err(|e| e.to_string())? else {
            return Ok(FirstSendProbeOutcome::NotApplicable);
        };
        if !first_send_unconfirmed(&task) {
            return Ok(FirstSendProbeOutcome::NotApplicable);
        }
        let initial = format!("initial-prompt-{task_id}");
        let replan = format!("{initial}-replan");
        if super::refused_send::waiting_account(&task, None).is_some()
            || super::refused_send::read_slot_prompt(&task).is_some_and(|queue| {
                queue
                    .refused_sends
                    .iter()
                    .any(|send| send.effect_id == initial || send.effect_id == replan)
            })
        {
            return Ok(FirstSendProbeOutcome::Waiting);
        }
        let mut state = parse_run_state(&task);
        let repairing = state.plan.is_none();
        let send_id = match state.plan.as_ref() {
            Some(plan) => plan.send_id.clone(),
            None => admitted_first_send_without_plan(&state)
                .expect("checked above")
                .send_id
                .clone(),
        };
        let Some(recorded) = state.send_by_id(&send_id).cloned() else {
            return Ok(FirstSendProbeOutcome::NotApplicable);
        };
        let Some(planned) = recorded
            .request
            .get("plan")
            .filter(|plan| plan.is_object())
            .cloned()
        else {
            return Ok(FirstSendProbeOutcome::NotApplicable);
        };
        let mut probe = state
            .first_send_probe
            .take()
            .filter(|probe| probe.send_id == send_id)
            .unwrap_or_else(|| FirstSendProbe {
                send_id: send_id.clone(),
                ..Default::default()
            });
        probe.probes += 1;
        let outcome = if repairing {
            // Never resend an already-admitted initial send. Backfill only after the
            // live session baseline validates the exact plan from its recorded request.
            state.plan = Some(crate::fetch_plan::admission::PlanRecord::from_plan(
                &planned, &send_id,
            )?);
            probe.last_answer =
                "was not asked: the saved initial run ID already proves admission".into();
            let outcome = self
                .confirm_first_send_baseline(&task, &recorded, &planned, &mut state, &mut probe)
                .await;
            if outcome == FirstSendProbeOutcome::Confirmed {
                outcome
            } else {
                // An old running worker must not become an expired launch merely
                // because a repair could not prove that its plan loaded.
                state.plan = None;
                if let FirstSendProbeOutcome::Failed(reason) = outcome {
                    probe.last_answer.push_str(&format!("; {reason}"));
                }
                FirstSendProbeOutcome::Waiting
            }
        } else {
            self.settle_first_send(&task, &recorded, &planned, &mut state, &mut probe, now)
                .await?
        };
        state.first_send_probe = Some(probe);
        self.update_run_state(task_id, state)
            .map_err(|error| error.to_string())?;
        Ok(outcome)
    }

    async fn settle_first_send(
        &self,
        task: &ManagerTaskRecord,
        recorded: &RecordedSend,
        planned: &Value,
        state: &mut LlmRunnerRunState,
        probe: &mut FirstSendProbe,
        now: i64,
    ) -> Result<FirstSendProbeOutcome, String> {
        let session = task.session_id.as_deref().unwrap_or_default();
        let send_id = recorded.send_id.as_str();
        let root = recorded
            .project_root
            .clone()
            .unwrap_or_else(|| task_project_root(&self.default_project_root, task));
        // Neither queued nor unknown: an earlier reply already said where the send went,
        // and only the plan confirmation is missing.
        if !state.queued_send_ids.iter().any(|id| id == send_id)
            && !state.unknown_send_ids.contains(send_id)
        {
            probe.last_answer =
                "was not asked: an earlier reply had already placed the send".into();
            return Ok(self
                .confirm_first_send_baseline(task, recorded, planned, state, probe)
                .await);
        }
        let session_scope = state.session_send_scope.clone();
        let scope = recorded.scope.as_ref().or(session_scope.as_ref());
        let follow = match crate::bus::broca_run_events::read_as(
            "first_send_probe",
            self.consumer
                .read_send_status_once(&root, session, scope, send_id),
        )
        .await
        {
            Ok(Some(follow)) => follow,
            Ok(None) => {
                probe.last_answer = "is not offered by this Broca".into();
                return Ok(waiting_on_runner(state, now).unwrap_or(FirstSendProbeOutcome::Waiting));
            }
            Err(error) => {
                probe.last_answer = format!("answered with an error ({error})");
                if let Some(wait) = waiting_on_runner(state, now) {
                    return Ok(wait);
                }
                return Ok(if super::runner_read_unavailable(&error) {
                    FirstSendProbeOutcome::RunnerUnavailable
                } else {
                    FirstSendProbeOutcome::Waiting
                });
            }
        };
        if let Some(wait) = state.first_send_wait_for_send(send_id).filter(|_| {
            !matches!(&follow, LlmRunnerSendFollow::Reply(reply) if reply.response.updates_runner_owned_send())
        }) {
            probe.last_answer = describe_runner_wait(wait, now);
            return Ok(waiting_on_runner(state, now).unwrap_or(FirstSendProbeOutcome::Waiting));
        }
        match &follow {
            LlmRunnerSendFollow::Reply(reply) => {
                state.observe_first_send_wait(send_id, reply.response.runner_wait(), now);
                if let Some(wait) = reply.response.runner_wait() {
                    probe.last_answer = describe_runner_wait(wait, now);
                    let outcome =
                        waiting_on_runner(state, now).unwrap_or(FirstSendProbeOutcome::Waiting);
                    adopt_first_send_reply(state, recorded, reply.response.clone());
                    return Ok(outcome);
                }
            }
            LlmRunnerSendFollow::UnknownSend => state.observe_first_send_wait(send_id, None, now),
            LlmRunnerSendFollow::TimedOut => (),
        }
        match follow {
            LlmRunnerSendFollow::Reply(reply)
                if self.hold_first_send_non_delivery(task, recorded, state, &reply, now)? =>
            {
                probe.last_answer = format!("answered {}", describe_reply(&reply.response));
                Ok(FirstSendProbeOutcome::Waiting)
            }
            LlmRunnerSendFollow::Reply(reply) => match reply.response {
                LlmRunnerSendResponse::Finished { run_id, reason }
                    if reason == "error" && reply.delivered.is_none() =>
                {
                    // Account admission can fail before any plan is loaded. The
                    // run error, not a baseline that can never appear, settles it.
                    let error = crate::bus::broca_run_events::read_as(
                        "first_send_probe",
                        self.consumer.send_run_error(&root, session, &run_id, scope),
                    )
                    .await
                    .map_err(|error| error.to_string())?;
                    let Some(error) =
                        error.filter(|error| !self.run_error_is_withdrawal(&error.error))
                    else {
                        return Ok(FirstSendProbeOutcome::Waiting);
                    };
                    let initial = format!("initial-prompt-{}", task.background_task_id);
                    for effect in [format!("{initial}-replan"), initial]
                        .into_iter()
                        .filter(|_| error.can_hold())
                    {
                        if self
                            .hold_ordered_admission(
                                task,
                                session,
                                &effect,
                                &run_id,
                                recorded,
                                state,
                                &error.error,
                                now,
                            )
                            .map_err(|error| error.to_string())?
                            .is_some()
                        {
                            return Ok(FirstSendProbeOutcome::Waiting);
                        }
                    }
                    adopt_first_send_reply(
                        state,
                        recorded,
                        LlmRunnerSendResponse::Finished { run_id, reason },
                    );
                    Ok(FirstSendProbeOutcome::Failed(error.error.to_string()))
                }
                response @ LlmRunnerSendResponse::NotDelivered { .. } => {
                    let description = describe_reply(&response);
                    probe.last_answer = format!("answered {description}");
                    adopt_first_send_reply(state, recorded, response);
                    Ok(FirstSendProbeOutcome::Failed(format!(
                        "the first send was {description}"
                    )))
                }
                response @ LlmRunnerSendResponse::Unknown => {
                    probe.last_answer = format!(
                        "answered that it holds the send, {}",
                        describe_reply(&response)
                    );
                    Ok(FirstSendProbeOutcome::Waiting)
                }
                response => {
                    probe.last_answer = format!(
                        "answered that it received the send ({})",
                        describe_reply(&response)
                    );
                    adopt_first_send_reply(state, recorded, response);
                    Ok(self
                        .confirm_first_send_baseline(task, recorded, planned, state, probe)
                        .await)
                }
            },
            LlmRunnerSendFollow::TimedOut => {
                probe.last_answer = "gave no answer within its deadline".into();
                Ok(waiting_on_runner(state, now)
                    .unwrap_or(FirstSendProbeOutcome::RunnerUnavailable))
            }
            LlmRunnerSendFollow::UnknownSend if probe.resent_at.is_some() => {
                probe.last_answer =
                    "answered unknown_send twice, before and after a same-id resend".into();
                Ok(FirstSendProbeOutcome::NeverReachedBroca)
            }
            LlmRunnerSendFollow::UnknownSend => {
                // Broca has no record of an id it once admitted only if it lost it; a
                // repeat could then run the brief twice. Resend only a send that no
                // reply ever placed.
                if state.send_submissions.contains_key(send_id)
                    || state.run_sends.values().any(|send| send.send_id == send_id)
                {
                    probe.last_answer =
                        "answered unknown_send, though an earlier reply had admitted the send"
                            .into();
                    return Ok(FirstSendProbeOutcome::Waiting);
                }
                probe.last_answer =
                    "answered unknown_send: Broca holds no record of the send".into();
                self.resend_first_send(task, recorded, planned, state, probe, now)
                    .await
            }
        }
    }

    /// Send the recorded first request again, byte for byte and under its own send id.
    async fn resend_first_send(
        &self,
        task: &ManagerTaskRecord,
        recorded: &RecordedSend,
        planned: &Value,
        state: &mut LlmRunnerRunState,
        probe: &mut FirstSendProbe,
        now: i64,
    ) -> Result<FirstSendProbeOutcome, String> {
        let session = task.session_id.as_deref().unwrap_or_default();
        let root = recorded
            .project_root
            .clone()
            .unwrap_or_else(|| task_project_root(&self.default_project_root, task));
        let frozen = recorded
            .scope
            .as_ref()
            .or(state.session_send_scope.as_ref());
        let scope = match self
            .frozen_send_scope(frozen, state.scoped_sends, task)
            .await
        {
            Ok(scope) => scope,
            Err(reason) => {
                probe.resend_result = Some(format!(
                    "was not made: the send scope is not synced ({reason})"
                ));
                return Ok(FirstSendProbeOutcome::Waiting);
            }
        };
        // Record the resend before the wire call, so a probe after a lost reply knows
        // the send id was already repeated.
        probe.resent_at = Some(now);
        probe.resend_result = Some("got no reply yet".into());
        let mut before = state.clone();
        before.first_send_probe = Some(probe.clone());
        self.update_run_state(&task.background_task_id, before)
            .map_err(|error| error.to_string())?;
        let bytes = match self
            .consumer
            .send_call(
                &root,
                session,
                scope.as_ref(),
                OP_SESSION_SEND,
                recorded.request.as_ref().clone(),
            )
            .await
        {
            Ok(bytes) => bytes,
            Err(error) => {
                // The error's kind only: the refusal is quoted in a size-limited notice,
                // and the first send's own failure already carries the full text.
                probe.resend_result = Some(format!(
                    "failed ({})",
                    call_failure_log::call_error_kind(&error)
                ));
                if let CallError::Module(body) = &error {
                    // The first call may still arrive, so the same request waits for the
                    // catalog under the same send ID.
                    let effect_id = state.effect_for_admission(&recorded.send_id).to_owned();
                    self.hold_direct_refusal(
                        task, session, &effect_id, true, recorded, body, state, None,
                    )
                    .map_err(|error| error.to_string())?;
                }
                return Ok(FirstSendProbeOutcome::Waiting);
            }
        };
        let reply = match self
            .consumer
            .decode_live_reply::<LlmRunnerSendReply>(OP_SESSION_SEND, &bytes)
            .await
        {
            Ok(response) => response,
            Err(error) => {
                probe.resend_result = Some(format!("got an unreadable reply ({error})"));
                return Ok(FirstSendProbeOutcome::Waiting);
            }
        };
        if self.hold_first_send_non_delivery(task, recorded, state, &reply, now)? {
            probe.resend_result = Some(format!("was answered {}", describe_reply(&reply.response)));
            return Ok(FirstSendProbeOutcome::Waiting);
        }
        let response = reply.response;
        if let Some(wait) = response.runner_wait() {
            state.observe_first_send_wait(&recorded.send_id, Some(wait), now);
            let outcome = waiting_on_runner(state, now).unwrap_or(FirstSendProbeOutcome::Waiting);
            probe.resend_result = Some(format!("was received ({})", describe_reply(&response)));
            adopt_first_send_reply(state, recorded, response);
            return Ok(outcome);
        }
        if matches!(response, LlmRunnerSendResponse::NotDelivered { .. }) {
            let description = describe_reply(&response);
            probe.resend_result = Some(format!("was answered {description}"));
            adopt_first_send_reply(state, recorded, response);
            return Ok(FirstSendProbeOutcome::Failed(format!(
                "the first send was {description}"
            )));
        }
        if matches!(response, LlmRunnerSendResponse::Unknown) {
            probe.resend_result = Some(format!("was answered {}", describe_reply(&response)));
            return Ok(FirstSendProbeOutcome::Waiting);
        }
        probe.resend_result = Some(format!("was received ({})", describe_reply(&response)));
        adopt_first_send_reply(state, recorded, response);
        if let Err(mismatch) = self
            .record_plan_baseline(state, planned, &bytes, &root, session, scope.as_ref())
            .await
        {
            return Ok(FirstSendProbeOutcome::Failed(format!(
                "plan_baseline_unconfirmed: the first send was resent under the same send id and admitted, but its plan did not match: {mismatch}"
            )));
        }
        Ok(if baseline_recorded(state) {
            FirstSendProbeOutcome::Confirmed
        } else {
            FirstSendProbeOutcome::Waiting
        })
    }

    /// Read `session.baseline` for a first send Broca has placed, and record it.
    async fn confirm_first_send_baseline(
        &self,
        task: &ManagerTaskRecord,
        recorded: &RecordedSend,
        planned: &Value,
        state: &mut LlmRunnerRunState,
        probe: &mut FirstSendProbe,
    ) -> FirstSendProbeOutcome {
        let session = task.session_id.as_deref().unwrap_or_default();
        let root = recorded
            .project_root
            .clone()
            .unwrap_or_else(|| task_project_root(&self.default_project_root, task));
        let frozen = recorded
            .scope
            .as_ref()
            .or(state.session_send_scope.as_ref());
        let scope = match self
            .frozen_send_scope(frozen, state.scoped_sends, task)
            .await
        {
            Ok(scope) => scope,
            Err(reason) => {
                probe.last_answer.push_str(&format!(
                    "; session.baseline was not read: the send scope is not synced ({reason})"
                ));
                return FirstSendProbeOutcome::Waiting;
            }
        };
        match self
            .consumer
            .session_baseline_read(&root, session, scope.as_ref())
            .await
        {
            Ok(crate::fetch_plan::admission::BaselineAnswer::Ready(baseline)) => {
                let plan = state.plan.as_mut().expect("a planned first send");
                match plan.record_baseline(state.refreshed_plan.as_ref().unwrap_or(planned), baseline) {
                    Ok(()) => FirstSendProbeOutcome::Confirmed,
                    Err(mismatch) => FirstSendProbeOutcome::Failed(format!(
                        "plan_baseline_unconfirmed: Broca admitted the first send, but its plan did not match: {mismatch}"
                    )),
                }
            }
            Ok(crate::fetch_plan::admission::BaselineAnswer::NotYet) => {
                probe
                    .last_answer
                    .push_str("; session.baseline answered not_yet");
                FirstSendProbeOutcome::Waiting
            }
            Err(error) => {
                probe
                    .last_answer
                    .push_str(&format!("; session.baseline failed ({error})"));
                if super::runner_read_unavailable(&error) {
                    FirstSendProbeOutcome::RunnerUnavailable
                } else {
                    FirstSendProbeOutcome::Waiting
                }
            }
        }
    }
}

fn describe_runner_wait(wait: &RunnerSendWait, now: i64) -> String {
    if now >= wait.expires_at_ms() {
        wait.not_started()
    } else {
        wait.progress()
    }
}

fn waiting_on_runner(state: &LlmRunnerRunState, now: i64) -> Option<FirstSendProbeOutcome> {
    let wait = state.first_send_runner_wait()?.wait.as_ref()?;
    Some(if now >= wait.expires_at_ms() {
        FirstSendProbeOutcome::RunnerUnavailable
    } else {
        FirstSendProbeOutcome::Waiting
    })
}

/// Record Broca's placement of the first send, as its own reply would have been recorded.
fn adopt_first_send_reply(
    state: &mut LlmRunnerRunState,
    recorded: &RecordedSend,
    response: LlmRunnerSendResponse,
) {
    state.unknown_send_ids.remove(&recorded.send_id);
    state.record_send_reply(
        &recorded.send_id,
        SendDelivery::of_request(&recorded.request),
        response,
    );
}

fn baseline_recorded(state: &LlmRunnerRunState) -> bool {
    state
        .plan
        .as_ref()
        .is_some_and(|plan| plan.baseline.as_ref().is_some_and(Value::is_object))
}

/// A scripted Broca for tests of the first-send probe: `session.send` and
/// `send.status` answer from their own queues, `session.baseline` from one value,
/// and every call is recorded.
#[cfg(any(test, feature = "test-support"))]
pub mod test_broca {
    use super::*;
    use std::collections::VecDeque;
    use std::sync::Mutex;

    /// One scripted answer to a call.
    #[derive(Clone, Debug)]
    pub enum Answer {
        /// Broca replied with this `result`.
        Reply(Value),
        /// Broca holds no record of the send id.
        UnknownSend,
        /// The call went out, and no reply came back before its deadline.
        OutcomeUnknown,
        /// The call never reached Broca.
        Unreachable,
    }

    pub struct FirstSendBroca {
        sends: Mutex<VecDeque<Answer>>,
        statuses: Mutex<VecDeque<Answer>>,
        /// What `session.baseline` answers: `ready` with this baseline, or `not_yet`.
        baseline: Mutex<Option<Value>>,
        calls: Mutex<Vec<(String, Value)>>,
    }

    impl FirstSendBroca {
        pub fn new(
            sends: impl IntoIterator<Item = Answer>,
            statuses: impl IntoIterator<Item = Answer>,
            baseline: Option<Value>,
        ) -> Arc<Self> {
            Arc::new(Self {
                sends: Mutex::new(sends.into_iter().collect()),
                statuses: Mutex::new(statuses.into_iter().collect()),
                baseline: Mutex::new(baseline),
                calls: Mutex::default(),
            })
        }

        pub fn consumer(self: &Arc<Self>) -> Arc<LlmRunnerConsumer> {
            Arc::new(crate::test_support::runner::consumer_with_raw_call_transport(self.clone()))
        }

        /// Script further answers to `send.status`.
        pub fn then_statuses(&self, answers: impl IntoIterator<Item = Answer>) {
            then(&self.statuses, answers);
        }

        /// Make `session.baseline` answer `ready` with `baseline`.
        pub fn set_baseline(&self, baseline: Value) {
            *self.baseline.lock().unwrap() = Some(baseline);
        }

        /// Script further answers to `session.send`.
        pub fn then_sends(&self, answers: impl IntoIterator<Item = Answer>) {
            then(&self.sends, answers);
        }

        /// Each call made as `(method, send_id)`, without role descriptions; the send
        /// id is empty for calls that carry none.
        pub fn calls(&self) -> Vec<(String, String)> {
            self.calls
                .lock()
                .unwrap()
                .iter()
                .map(|(method, params)| {
                    (
                        method.clone(),
                        params["send_id"].as_str().unwrap_or_default().to_owned(),
                    )
                })
                .collect()
        }

        /// The params of every `session.send` call, in order.
        pub fn send_params(&self) -> Vec<Value> {
            self.calls
                .lock()
                .unwrap()
                .iter()
                .filter(|(method, _)| method == OP_SESSION_SEND)
                .map(|(_, params)| params.clone())
                .collect()
        }
    }

    /// Queue `answers`, ending a lone lasting `OutcomeUnknown` first.
    fn then(script: &Mutex<VecDeque<Answer>>, answers: impl IntoIterator<Item = Answer>) {
        let mut script = script.lock().unwrap();
        if script.len() == 1 && matches!(script[0], Answer::OutcomeUnknown) {
            script.clear();
        }
        script.extend(answers);
    }

    /// The next scripted answer. A lone remaining `OutcomeUnknown` answers every
    /// further call, because core repeats a keyed send whose reply was lost for a
    /// while before it gives up; scripting more answers ends that loss.
    fn answer(script: &Mutex<VecDeque<Answer>>, method: &str) -> Result<Value, CallError> {
        let mut script = script.lock().unwrap();
        let next = if script.len() == 1 && matches!(script[0], Answer::OutcomeUnknown) {
            Answer::OutcomeUnknown
        } else {
            script
                .pop_front()
                .unwrap_or_else(|| panic!("an unscripted {method} call"))
        };
        match next {
            Answer::Reply(result) => Ok(result),
            Answer::UnknownSend => Err(CallError::Module(
                serde_json::from_value(
                    json!({"code":"unknown_send","message":"no record of the send id"}),
                )
                .unwrap(),
            )),
            Answer::OutcomeUnknown => Err(CallError::OutcomeUnknown(
                "request on channel 7 timed out at its deadline".into(),
            )),
            Answer::Unreachable => Err(CallError::NotSent("connection lost".into())),
        }
    }

    impl RawCallTransport for FirstSendBroca {
        fn call<'a>(
            &'a self,
            _: RouteTarget,
            _: BindIdentity,
            body: Vec<u8>,
            _: CallOptions,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>,
        > {
            Box::pin(async move {
                let request: Value = serde_json::from_slice(&body).unwrap();
                let method = request["method"].as_str().unwrap().to_owned();
                if method != "role.describe" {
                    self.calls
                        .lock()
                        .unwrap()
                        .push((method.clone(), request["params"].clone()));
                }
                let result = match method.as_str() {
                    "role.describe" => Ok(json!({
                        "majors":[{"version":"llm-runner/v1","ops":["session.baseline"]}],
                        "capabilities":["delivery_order","send_status","plans"],
                    })),
                    OP_SESSION_SEND => answer(&self.sends, &method),
                    "session.send_status" => answer(&self.statuses, &method),
                    crate::fetch_plan::admission::OP_SESSION_BASELINE => {
                        Ok(match self.baseline.lock().unwrap().clone() {
                            Some(baseline) => json!({"state":"ready","baseline":baseline}),
                            None => json!({"state":"not_yet"}),
                        })
                    }
                    OP_SESSION_RETRACT => Ok(json!("not_pending")),
                    OP_RUN_CANCEL => Ok(json!("ack")),
                    OP_RUN_STATUS => Ok(crate::broca_queued_refusal_samples::sample(
                        "after.run.status.json",
                    )),
                    other => panic!("unexpected call {other}"),
                }?;
                Ok(serde_json::to_vec(&json!({ "result": result })).unwrap())
            })
        }
    }
}

#[cfg(test)]
mod broca_plan_notes_tests {
    use super::*;
    use crate::broca_plan_notes_samples as notes;

    #[tokio::test]
    async fn broca_plan_notes_first_send_recovery_confirms_matching_plan() {
        let scratch = prefrontal_test_support::ScratchDir::new("first-send-plan-notes");
        let store = crate::test_support::runner::store_with_broca_task(&scratch, "worker");
        let task = store.get_task("bg_scope_refusal").unwrap().unwrap();
        for (name, bytes) in notes::BASELINES {
            let baseline = notes::result(bytes)["baseline"].clone();
            let planned = notes::plan(name != &"applied");
            let broca = test_broca::FirstSendBroca::new([], [], Some(baseline.clone()));
            let executor = LlmRunnerEffectExecutor::new(
                broca.consumer(),
                store.clone(),
                scratch.path().to_owned(),
                Default::default(),
            );
            let recorded = RecordedSend {
                send_id: "first".into(),
                request: json!({"send_id":"first","plan":planned}).into(),
                project_root: Some(scratch.path().to_owned()),
                scope: None,
            };
            let mut state = LlmRunnerRunState {
                plan: Some(
                    crate::fetch_plan::admission::PlanRecord::from_plan(&planned, "first").unwrap(),
                ),
                ..Default::default()
            };
            let outcome = executor
                .confirm_first_send_baseline(
                    &task,
                    &recorded,
                    &planned,
                    &mut state,
                    &mut FirstSendProbe::default(),
                )
                .await;
            assert_eq!(outcome, FirstSendProbeOutcome::Confirmed, "{name}");
            assert_eq!(state.plan.unwrap().baseline, Some(baseline), "{name}");
            assert_eq!(
                broca.calls(),
                [("session.baseline".into(), String::new())],
                "{name}"
            );
        }
    }
}

#[cfg(test)]
mod queued_refusal_tests {
    use super::*;

    #[tokio::test]
    async fn vault_wait_first_prompt_keeps_the_plan_and_pauses_both_retry_cycles() {
        use super::super::send_terminal_0853_tests::vault_wait_v1_tests as vault;
        use prefrontal_core::effects::RecordIntentInput;
        use test_broca::{Answer, FirstSendBroca};

        let scratch = prefrontal_test_support::ScratchDir::new("vault-first-send");
        let store = crate::test_support::runner::store_with_broca_task(&scratch, "worker");
        let id = "bg_scope_refusal";
        let effect = "initial-prompt-bg_scope_refusal";
        let mut task = store.get_task(id).unwrap().unwrap();
        task.agent = Some("mason".into());
        let [pending, status] = vault::pending();
        let since = pending["send_awaits"]["since_ms"].as_i64().unwrap();
        let deadline = pending["send_awaits"]["deadline_ms"].as_i64().unwrap();
        task.started_at = Some(since - 10_000);
        store
            .record_routing_retry_effect(
                &RecordIntentInput {
                    effect_id: effect.into(),
                    task_id: Some(id.into()),
                    effect_type: "prompt_session".into(),
                    target_session: Some("worker".into()),
                    owner_provider: prefrontal_core::manager::BROCA_SUBSTRATE_OWNER.into(),
                    intent_epoch: 0,
                    transport: Some("in_process".into()),
                    payload_json: "{}".into(),
                    reconcile_deadline: None,
                },
                "account_selection_refused",
                "{}",
                since,
                since,
            )
            .unwrap();
        let [_, terminal] = vault::not_delivered();
        let broca = FirstSendBroca::new(
            [],
            [Answer::Reply(status), Answer::Reply(terminal.clone())],
            None,
        );
        let executor = LlmRunnerEffectExecutor::new(
            broca.consumer(),
            store.clone(),
            scratch.path().to_owned(),
            Default::default(),
        );
        let plan = json!({"items":[]});
        let recorded = RecordedSend {
            send_id: effect.into(),
            request: json!({"send_id":effect,"prompt":"same words","plan":plan}).into(),
            project_root: Some(scratch.path().to_owned()),
            scope: None,
        };
        let mut state = LlmRunnerRunState {
            plan: Some(crate::fetch_plan::admission::PlanRecord {
                identity: "plan".into(),
                composition_digest: "plan".into(),
                send_id: effect.into(),
                baseline: None,
                granted_capabilities: vec![],
            }),
            last_send: Some(recorded.clone()),
            ..Default::default()
        };
        state.record_send_reply(
            effect,
            SendDelivery::Queue,
            serde_json::from_value(pending).unwrap(),
        );
        let mut probe = FirstSendProbe::default();
        assert_eq!(
            executor
                .settle_first_send(
                    &task,
                    &recorded,
                    &plan,
                    &mut state,
                    &mut probe,
                    deadline - 1
                )
                .await
                .unwrap(),
            FirstSendProbeOutcome::Waiting
        );
        assert_eq!(
            state
                .first_send_runner_wait()
                .unwrap()
                .wait
                .as_ref()
                .unwrap()
                .expires_at_ms(),
            deadline + 2_000
        );
        task.substrate_run_json = Some(serde_json::to_string(&state).unwrap());
        assert!(!crate::task_lifecycle::work_service::WorkService::broca_mason_plan_confirmation_expired(&task, deadline - 1));
        assert_eq!(
            executor
                .settle_first_send(&task, &recorded, &plan, &mut state, &mut probe, deadline)
                .await
                .unwrap(),
            FirstSendProbeOutcome::Waiting
        );
        let live = store.get_task(id).unwrap().unwrap();
        let kept = refused_send::read_slot_prompt(&live)
            .unwrap()
            .refused_sends
            .remove(0);
        assert_eq!(
            kept.recorded.send_id,
            format!("{effect}-account-after-run-vault-1")
        );
        let mut expected = recorded.request.as_ref().clone();
        expected["send_id"] = json!(kept.recorded.send_id);
        assert_eq!(kept.recorded.request.as_ref(), &expected);
        assert_eq!(kept.first_refused_at, deadline);
        assert_eq!(kept.attempts, 0);
        task.progress_json = live.progress_json.clone();
        task.substrate_run_json = Some(serde_json::to_string(&state).unwrap());
        assert!(!crate::task_lifecycle::work_service::WorkService::broca_mason_plan_confirmation_expired(&task, deadline + 300_000));

        // The same facts may be read again before or after a restart.
        let mut state: LlmRunnerRunState =
            serde_json::from_str(task.substrate_run_json.as_ref().unwrap()).unwrap();
        let run = vault::run_error();
        assert_eq!(
            executor
                .hold_ordered_admission(
                    &live,
                    "worker",
                    effect,
                    run["run_id"].as_str().unwrap(),
                    &recorded,
                    &mut state,
                    &run["error"],
                    deadline + 1
                )
                .unwrap(),
            Some(kept.retry_at)
        );
        state.record_admission_retry(&kept, kept.retry_at);
        assert_eq!(state.plan.as_ref().unwrap().send_id, kept.recorded.send_id);
        assert_eq!(state.first_send_runner_wait().unwrap().paused_ms, 301_000);

        let mut pending = vault::pending()[0].clone();
        pending["send_awaits"]["since_ms"] = json!(kept.retry_at);
        pending["send_awaits"]["deadline_ms"] = json!(kept.retry_at + 300_000);
        let wait = RunnerSendWait::from_pending(&pending).unwrap();
        state.observe_first_send_wait(&kept.recorded.send_id, Some(&wait), kept.retry_at);
        let mut terminal = terminal;
        terminal["run_id"] = json!("run-vault-2");
        let reply = serde_json::from_value(terminal).unwrap();
        let retry_at = executor
            .hold_vault_non_delivery(
                &live,
                "worker",
                effect,
                &kept.recorded,
                &mut state,
                &reply,
                wait.deadline_ms,
            )
            .unwrap()
            .unwrap();
        let second = refused_send::read_slot_prompt(&store.get_task(id).unwrap().unwrap())
            .unwrap()
            .refused_sends
            .remove(0);
        assert_eq!(second.attempts, 1);
        assert_eq!(second.first_refused_at, deadline);
        assert_eq!(
            second.recorded.send_id,
            format!("{effect}-account-after-run-vault-2")
        );
        assert_eq!(retry_at, wait.deadline_ms + 2_000);
        state.record_admission_retry(&second, retry_at);
        assert_eq!(state.first_send_runner_wait().unwrap().paused_ms, 603_000);
        task.progress_json = None;
        task.substrate_run_json = Some(serde_json::to_string(&state).unwrap());
        assert!(!crate::task_lifecycle::work_service::WorkService::broca_mason_plan_confirmation_expired(&task, retry_at + 289_999));
        assert!(
            crate::task_lifecycle::work_service::WorkService::broca_mason_plan_confirmation_expired(
                &task,
                retry_at + 290_000
            )
        );

        let run_id = "delivered-before-error";
        state.record_active_reply(effect, SendDelivery::Queue, run_id.into());
        state.observe_run(run_id, Some(HarnessRunObservation::Error));
        assert!(state.active_run_id.is_none());
        assert!(state.run_sends.contains_key(run_id));
        assert_eq!(
            executor
                .hold_ordered_admission(
                    &live,
                    "worker",
                    effect,
                    run_id,
                    &recorded,
                    &mut state,
                    &run["error"],
                    retry_at
                )
                .unwrap(),
            None,
            "a delivered run remains ineligible for replay after it stops being active"
        );
    }

    #[tokio::test]
    async fn captured_ordered_capacity_wait_retains_the_effect_and_uses_a_fresh_wire_id() {
        use prefrontal_core::effects::{EffectStore, RecordIntentInput};
        use test_broca::FirstSendBroca;
        let scratch = prefrontal_test_support::ScratchDir::new("ordered-capacity-first-send");
        let store = crate::test_support::runner::store_with_broca_task(&scratch, "worker");
        let task = store.get_task("bg_scope_refusal").unwrap().unwrap();
        let broca = FirstSendBroca::new([], [], None);
        let executor = LlmRunnerEffectExecutor::new(
            broca.consumer(),
            store.clone(),
            scratch.path().to_owned(),
            Default::default(),
        );
        let body: Value = serde_json::from_str(include_str!("../../../../test-vectors/broca-capacity-refusal-1125/admission-ordered.run.status.json")).unwrap();
        let error = &body["result"]["error"];
        let reset = error["resets_at_ms"].as_i64().unwrap();
        let now = reset - 60_000;
        let effect = "initial-prompt-bg_scope_refusal";
        store
            .record_routing_retry_effect(
                &RecordIntentInput {
                    effect_id: effect.into(),
                    task_id: Some(task.background_task_id.clone()),
                    effect_type: "prompt_session".into(),
                    target_session: Some("worker".into()),
                    owner_provider: prefrontal_core::manager::BROCA_SUBSTRATE_OWNER.into(),
                    intent_epoch: 0,
                    transport: Some("in_process".into()),
                    payload_json: "{}".into(),
                    reconcile_deadline: None,
                },
                "account_selection_refused",
                "{}",
                now,
                now,
            )
            .unwrap();
        let recorded = RecordedSend {
            send_id: effect.into(),
            request: json!({"send_id":effect,"prompt":"same prompt"}).into(),
            project_root: Some(scratch.path().into()),
            scope: None,
        };
        let mut state = LlmRunnerRunState::default();
        state.record_send_reply(
            effect,
            SendDelivery::Queue,
            LlmRunnerSendResponse::Pending {
                submission_id: Some("submission".into()),
                send_awaits: None,
            },
        );
        assert_eq!(
            executor
                .hold_ordered_admission(
                    &task,
                    "worker",
                    effect,
                    "failed-run",
                    &recorded,
                    &mut state,
                    error,
                    now
                )
                .unwrap(),
            Some(reset)
        );
        assert!(state.queued_send_ids.is_empty());
        let live = store.get_task(&task.background_task_id).unwrap().unwrap();
        let pending = super::super::refused_send::read_slot_prompt(&live)
            .unwrap()
            .refused_sends
            .remove(0);
        assert_eq!(pending.effect_id, effect);
        assert_ne!(pending.recorded.send_id, effect);
        assert_eq!(
            pending.recorded.request["send_id"],
            pending.recorded.send_id
        );
        assert_eq!(pending.recorded.request["prompt"], "same prompt");
        assert_eq!(pending.retry_at, reset);
        let intent = store.get_intent(effect).unwrap().unwrap();
        let wait = crate::routing_wait::RoutingWait::from_error_json(intent.error_json.as_deref())
            .unwrap();
        assert!(!wait.recheck_due(intent.next_reconcile_at, reset - 1));
        assert!(wait.recheck_due(intent.next_reconcile_at, reset));
        assert!(broca.calls().is_empty());
    }

    #[cfg(test)]
    #[tokio::test]
    async fn queued_refusal_first_send_probe_fails_with_routing_code_without_waiting_for_baseline()
    {
        use crate::broca_queued_refusal_samples::sample;
        use test_broca::{Answer, FirstSendBroca};
        let scratch = prefrontal_test_support::ScratchDir::new("queued-refusal-first-send");
        let store = crate::test_support::runner::store_with_broca_task(&scratch, "worker");
        let task = store.get_task("bg_scope_refusal").unwrap().unwrap();
        let broca =
            FirstSendBroca::new([], [Answer::Reply(sample("after.send.status.json"))], None);
        let executor = LlmRunnerEffectExecutor::new(
            broca.consumer(),
            store,
            scratch.path().to_owned(),
            Default::default(),
        );
        let send = RecordedSend {
            send_id: "first".into(),
            request: json!({"send_id":"first"}).into(),
            project_root: Some(scratch.path().to_owned()),
            scope: None,
        };
        let mut state = LlmRunnerRunState::default();
        state.record_send_reply(
            "first",
            SendDelivery::Queue,
            serde_json::from_value(sample("before.send.status.json")).unwrap(),
        );
        let mut probe = FirstSendProbe::default();
        let outcome = executor
            .settle_first_send(&task, &send, &json!({}), &mut state, &mut probe, now_ms())
            .await
            .unwrap();
        assert!(
            matches!(outcome, FirstSendProbeOutcome::Failed(ref reason) if reason.contains("routing_unavailable")),
            "{outcome:?}"
        );
        assert!(state.queued_send_ids.is_empty());
        assert!(!broca
            .calls()
            .iter()
            .any(|(method, _)| method == OP_SESSION_SEND || method == "session.baseline"));
    }

    async fn assert_terminal_not_delivered(via_resend: bool) {
        use test_broca::{Answer, FirstSendBroca};
        for refusal in super::super::send_terminal_0853_tests::not_delivered_samples()
            .into_iter()
            .chain(super::super::send_terminal_0853_tests::host_refused_samples())
        {
            let scratch = prefrontal_test_support::ScratchDir::new("terminal-first-send");
            let store = crate::test_support::runner::store_with_broca_task(&scratch, "worker");
            let task = store.get_task("bg_scope_refusal").unwrap().unwrap();
            let reason = refusal["reason"].as_str().unwrap();
            let broca = if via_resend {
                FirstSendBroca::new(
                    [Answer::Reply(refusal.clone())],
                    [Answer::UnknownSend],
                    None,
                )
            } else {
                FirstSendBroca::new([], [Answer::Reply(refusal.clone())], None)
            };
            let executor = LlmRunnerEffectExecutor::new(
                broca.consumer(),
                store,
                scratch.path().to_owned(),
                Default::default(),
            );
            let send = RecordedSend {
                send_id: "first".into(),
                request: json!({"send_id":"first","prompt":"start","plan":{}}).into(),
                project_root: Some(scratch.path().to_owned()),
                scope: None,
            };
            let mut state = LlmRunnerRunState {
                last_send: Some(send.clone()),
                unknown_send_ids: ["first".into()].into(),
                ..Default::default()
            };
            if !via_resend {
                state.record_send_reply(
                    "first",
                    SendDelivery::Queue,
                    serde_json::from_value(super::super::send_terminal_0853_tests::pending_sample())
                        .unwrap(),
                );
            }
            let mut probe = FirstSendProbe::default();
            let outcome = executor
                .settle_first_send(&task, &send, &json!({}), &mut state, &mut probe, now_ms())
                .await
                .unwrap();
            assert!(
                matches!(outcome, FirstSendProbeOutcome::Failed(ref message) if message.contains("not delivered") && message.contains(reason)),
                "{outcome:?}"
            );
            assert!(state.unknown_send_ids.is_empty());
            assert!(state.queued_send_ids.is_empty() && state.queued_submission_ids.is_empty());
            assert!(state.active_run_id.is_none() && state.latest_run_id.is_none());
            assert!(state.run_sends.is_empty());
            assert_eq!(probe.resent_at.is_some(), via_resend);
            assert!(if via_resend {
                probe.resend_result.as_deref().unwrap().contains(reason)
            } else {
                probe.last_answer.contains(reason)
            });
            let mut expected = vec![("session.send_status".into(), "first".into())];
            if via_resend {
                expected.push((OP_SESSION_SEND.into(), "first".into()));
            }
            assert_eq!(broca.calls(), expected);
        }
    }

    #[cfg(test)]
    #[tokio::test]
    async fn send_terminal_0853_first_send_status_ends_the_probe_as_not_sent() {
        assert_terminal_not_delivered(false).await;
    }

    #[cfg(test)]
    #[tokio::test]
    async fn send_terminal_0853_first_send_resend_refusal_ends_the_probe_as_not_sent() {
        assert_terminal_not_delivered(true).await;
    }
}

#[cfg(test)]
mod send_early_tests {
    use super::*;

    #[cfg(test)]
    #[tokio::test]
    async fn runner_send_early_first_send_probe_keeps_pending_allocation_out_of_run_state() {
        use crate::runner_send_early_samples as samples;
        use test_broca::{Answer, FirstSendBroca};
        for pending in samples::pending() {
            let scratch = prefrontal_test_support::ScratchDir::new("early-first-send");
            let store = crate::test_support::runner::store_with_broca_task(&scratch, "worker");
            let task = store.get_task("bg_scope_refusal").unwrap().unwrap();
            let broca = FirstSendBroca::new(
                [],
                [
                    Answer::Reply(pending.value()),
                    Answer::Reply(samples::sample("send-not-delivered-v4", "02")),
                ],
                None,
            );
            let executor = LlmRunnerEffectExecutor::new(
                broca.consumer(),
                store,
                scratch.path().to_owned(),
                Default::default(),
            );
            let send = RecordedSend {
                send_id: "first".into(),
                request: json!({"send_id":"first","prompt":"start","plan":{}}).into(),
                project_root: Some(scratch.path().to_owned()),
                scope: None,
            };
            let mut state = LlmRunnerRunState {
                last_send: Some(send.clone()),
                ..Default::default()
            };
            state.record_send_reply(
                "first",
                SendDelivery::Queue,
                serde_json::from_value(pending.value()).unwrap(),
            );
            let mut probe = FirstSendProbe::default();
            let outcome = executor
                .settle_first_send(&task, &send, &json!({}), &mut state, &mut probe, now_ms())
                .await
                .unwrap();
            assert!(
                matches!(outcome, FirstSendProbeOutcome::Waiting),
                "{}/{}: {outcome:?}",
                pending.set,
                pending.file
            );
            assert_eq!(state.queued_send_ids, ["first"]);
            assert!(state.active_run_id.is_none() && state.latest_run_id.is_none());
            assert!(state.run_sends.is_empty());
            assert!(state.mason_initial_started_at.is_none());
            assert!(state.completed_steers.is_empty());
            let outcome = executor
                .settle_first_send(&task, &send, &json!({}), &mut state, &mut probe, now_ms())
                .await
                .unwrap();
            assert!(
                matches!(outcome, FirstSendProbeOutcome::Failed(ref reason) if reason.contains("not delivered") && reason.contains("handover_failed")),
                "{outcome:?}"
            );
            assert!(state.queued_send_ids.is_empty());
            assert!(state.active_run_id.is_none() && state.latest_run_id.is_none());
            assert!(state.run_sends.is_empty());
            assert!(state.mason_initial_started_at.is_none());
            assert!(!broca
                .calls()
                .iter()
                .any(|(method, _)| method == OP_SESSION_SEND || method == OP_RUN_STATUS));
            assert_eq!(
                broca
                    .calls()
                    .iter()
                    .filter(|(method, _)| method == "session.send_status")
                    .count(),
                2
            );
        }
    }
}

#[cfg(test)]
mod send_early_status_tests {
    use super::*;

    #[tokio::test]
    async fn broca_immediate_turn_first_send_probe_and_starting_state() {
        use test_broca::{Answer, FirstSendBroca};

        let scratch = prefrontal_test_support::ScratchDir::new("immediate-first-send");
        let store = crate::test_support::runner::store_with_broca_task(&scratch, "worker");
        let task = store.get_task("bg_scope_refusal").unwrap().unwrap();
        for sample in crate::broca_immediate_turn_samples::samples() {
            let file = &sample.file;
            let planned = json!({});
            let mut request = json!({"send_id":"first","prompt":"start","plan":planned});
            if !sample.delivery.is_null() {
                request["delivery"] = sample.delivery.clone();
            }
            let send = RecordedSend {
                send_id: "first".into(),
                request: request.into(),
                project_root: Some(scratch.path().to_owned()),
                scope: None,
            };
            let mut state = LlmRunnerRunState {
                last_send: Some(send.clone()),
                unknown_send_ids: [send.send_id.clone()].into_iter().collect(),
                ..Default::default()
            };
            if sample.method == OP_SESSION_SEND {
                let response = serde_json::from_value(sample.body()).unwrap();
                adopt_first_send_reply(&mut state, &send, response);
            } else {
                let broca = FirstSendBroca::new([], [Answer::Reply(sample.body())], None);
                let executor = LlmRunnerEffectExecutor::new(
                    broca.consumer(),
                    store.clone(),
                    scratch.path().to_owned(),
                    Default::default(),
                );
                executor
                    .settle_first_send(
                        &task,
                        &send,
                        &planned,
                        &mut state,
                        &mut FirstSendProbe::default(),
                        now_ms(),
                    )
                    .await
                    .unwrap_or_else(|error| panic!("{file}: {error}"));
                assert!(broca.send_params().is_empty(), "{file}");
            }
            assert!(state.unknown_send_ids.is_empty(), "{file}");
            assert_eq!(
                state.latest_run_id.as_deref(),
                Some(sample.run_id),
                "{file}"
            );
            assert_eq!(
                state.active_run_id.as_deref(),
                (!sample.finished).then_some(sample.run_id),
                "{file}"
            );
            assert_eq!(state.run_sends.get(sample.run_id), Some(&send), "{file}");
            assert!(state.pending_steers.is_empty(), "{file}");
            println!("{file}: PASS (worker first-send placement)");
        }
    }

    #[cfg(test)]
    #[tokio::test]
    async fn runner_send_early_first_send_status_matrix_preserves_unknown_and_refusal() {
        use crate::runner_send_early_samples::{self as samples, Outcome};
        use test_broca::{Answer, FirstSendBroca};
        for sample in samples::sends().filter(|sample| sample.outcome != Outcome::Pending) {
            let scratch = prefrontal_test_support::ScratchDir::new("early-first-send-status");
            let store = crate::test_support::runner::store_with_broca_task(&scratch, "worker");
            let task = store.get_task("bg_scope_refusal").unwrap().unwrap();
            let broca = FirstSendBroca::new([], [Answer::Reply(sample.value())], None);
            let executor = LlmRunnerEffectExecutor::new(
                broca.consumer(),
                store,
                scratch.path().to_owned(),
                Default::default(),
            );
            let send = RecordedSend {
                send_id: "first".into(),
                request: json!({"send_id":"first","prompt":"start","plan":{}}).into(),
                project_root: Some(scratch.path().to_owned()),
                scope: None,
            };
            let mut state = LlmRunnerRunState {
                last_send: Some(send.clone()),
                ..Default::default()
            };
            state.record_send_reply(
                "first",
                SendDelivery::Queue,
                serde_json::from_value(samples::sample("send-not-delivered-v4", "01")).unwrap(),
            );
            let outcome = executor
                .settle_first_send(
                    &task,
                    &send,
                    &json!({}),
                    &mut state,
                    &mut FirstSendProbe::default(),
                    now_ms(),
                )
                .await
                .unwrap();
            match sample.outcome {
                Outcome::NotDelivered => {
                    assert!(
                        matches!(outcome, FirstSendProbeOutcome::Failed(ref reason) if reason.contains(sample.value()["reason"].as_str().unwrap())),
                        "{}/{}: {outcome:?}",
                        sample.set,
                        sample.file
                    );
                    assert!(state.queued_send_ids.is_empty());
                    assert!(state.active_run_id.is_none() && state.latest_run_id.is_none());
                    assert!(state.run_sends.is_empty());
                }
                Outcome::Unknown => {
                    assert!(matches!(outcome, FirstSendProbeOutcome::Waiting));
                    assert_eq!(state.queued_send_ids, ["first"]);
                    assert!(state.active_run_id.is_none() && state.latest_run_id.is_none());
                    assert!(state.run_sends.is_empty());
                }
                Outcome::Active | Outcome::Delivered => {
                    assert!(matches!(outcome, FirstSendProbeOutcome::Waiting));
                    assert_eq!(
                        state.latest_run_id.as_deref(),
                        sample.value()["run_id"].as_str()
                    );
                }
                _ => unreachable!(),
            }
            assert!(broca.send_params().is_empty());
            assert_eq!(
                broca
                    .calls()
                    .iter()
                    .filter(|(method, _)| method == "session.send_status")
                    .count(),
                1
            );
        }
    }
}
