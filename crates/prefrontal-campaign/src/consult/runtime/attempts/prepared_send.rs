use super::*;
use prefrontal_base::llm_runner_consumer::{LlmRunnerSendResponse, RunnerSendWait, SpendingWait};
use prefrontal_core::consult::AttemptTrigger;
use prefrontal_core::spending_wait::SPENDING_SEND_STATUS_LOSS_MS;

type Delivery =
    Result<Result<LlmRunnerSendResponse, LlmRunnerConsumerError>, tokio::time::error::Elapsed>;

pub(super) fn saved_runner_receipt(attempt: &LlmAttemptRecord) -> Option<LlmRunnerSendResponse> {
    let context = attempt.registry_context_json.as_deref()?;
    let context: Value = serde_json::from_str(context).ok()?;
    let receipt = if let Some((_, marker)) = consult_continuation_marker(attempt) {
        marker["receipt"].clone()
    } else if context["brocaSend"]["sendId"] == attempt.send_id {
        context["brocaSend"]["receipt"].clone()
    } else {
        return None;
    };
    serde_json::from_value(receipt).ok()
}

fn status_missing_since(attempt: &LlmAttemptRecord) -> Option<i64> {
    let context: Value = serde_json::from_str(attempt.registry_context_json.as_deref()?).ok()?;
    (context["brocaSend"]["sendId"] == attempt.send_id)
        .then(|| context["brocaSend"]["statusMissingSinceMs"].as_i64())
        .flatten()
}

pub(super) fn prepared_consult_body(
    ports: &dyn CampaignPorts,
    attempt: &LlmAttemptRecord,
) -> Option<String> {
    match ports.store().get_llm_attempt_payload(&attempt.attempt_id) {
        Ok(Some(payload)) => Some(payload),
        Ok(None) => {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: prepared consult attempt {} has no payload row",
                attempt.attempt_id
            );
            None
        }
        Err(error) => {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: payload lookup failed for consult attempt {}: {error}",
                attempt.attempt_id
            );
            None
        }
    }
}

pub(super) fn can_follow(
    ports: &dyn CampaignPorts,
    current: Option<&LlmAttemptRecord>,
    attempt: &LlmAttemptRecord,
) -> Result<bool, LlmRunnerConsumerError> {
    let journaled = current
        .and_then(|current| current.registry_context_json.as_deref())
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .is_some_and(|context| context["brocaSend"]["sendId"] == attempt.send_id);
    if !journaled {
        return Ok(false);
    }
    ports
        .store()
        .attempt_broca_refusal(&attempt.session_id, &attempt.send_id)
        .map(|refusal| refusal.is_none())
        .map_err(|error| LlmRunnerConsumerError::Message(error.to_string()))
}

impl CampaignService {
    fn spending_send_status_missing(
        &self,
        ports: &dyn CampaignPorts,
        attempt: &LlmAttemptRecord,
        consumer_reports_gone: bool,
        now: i64,
    ) {
        let deadline = status_missing_since(attempt)
            .unwrap_or(now)
            .saturating_add(SPENDING_SEND_STATUS_LOSS_MS);
        if consumer_reports_gone
            || self
                .work
                .runner_outage_for(&Self::consult_worker_placement(attempt).module)
                .is_some_and(|outage| outage.is_gone())
            || now >= deadline
        {
            self.end_unknown_seat(ports, attempt, now);
        } else {
            let next = now
                .saturating_add(CONSULT_RUNNER_WAIT_POLL_MS)
                .min(deadline);
            attempt_write_applied(
                &attempt.attempt_id,
                "reschedule runner send wait",
                ports.store().reschedule_attempt_without_spending_status(
                    &attempt.attempt_id,
                    &attempt.send_id,
                    now,
                    next,
                ),
            );
        }
    }

    pub(crate) fn settle_consult_spending_wait(
        &self,
        ports: &dyn CampaignPorts,
        attempt: &LlmAttemptRecord,
        wait: SpendingWait,
        now: i64,
    ) {
        let mut error = json!({"code": wait.code(), "retryable": true});
        super::review_reseat::PreStartSeatRefusal::AskAgain.record(&mut error);
        let error = error.to_string();
        let result = if attempt.state == LlmAttemptState::Prepared {
            ports
                .store()
                .fail_llm_attempt_send(&attempt.attempt_id, &error, now)
        } else {
            ports
                .store()
                .reject_llm_attempt_reply(&attempt.attempt_id, &error, None, now)
        };
        if attempt_write_applied(&attempt.attempt_id, wait.code(), result) {
            self.kick_consult(ports, attempt.consult_id.clone());
        }
    }

    pub(super) fn settle_runner_send_wait(
        &self,
        ports: &dyn CampaignPorts,
        attempt: &LlmAttemptRecord,
        wait: &RunnerSendWait,
        now: i64,
    ) {
        if wait.is_spending_wait() || now < wait.expires_at_ms() {
            let next = now.saturating_add(CONSULT_RUNNER_WAIT_POLL_MS);
            let next = if wait.is_spending_wait() {
                next
            } else {
                next.min(wait.expires_at_ms())
            };
            attempt_write_applied(
                &attempt.attempt_id,
                "reschedule runner send wait",
                ports
                    .store()
                    .reschedule_llm_attempt(&attempt.attempt_id, next, now),
            );
            return;
        }
        let error = json!({"code":"runner_unavailable", "detail":wait.not_started(), "send_outcome":"not_started"}).to_string();
        let result = if attempt.state == LlmAttemptState::Prepared {
            ports
                .store()
                .fail_llm_attempt_send(&attempt.attempt_id, &error, now)
        } else {
            ports
                .store()
                .reject_llm_attempt_reply(&attempt.attempt_id, &error, None, now)
        };
        if attempt_write_applied(&attempt.attempt_id, "runner did not start send", result) {
            self.kick_consult(ports, attempt.consult_id.clone());
        }
    }

    pub(super) fn settle_saved_prepared_receipt(
        &self,
        ports: &dyn CampaignPorts,
        current: &LlmAttemptRecord,
        now: i64,
    ) -> bool {
        let receipt = current
            .registry_context_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            .filter(|context| context["brocaSend"]["sendId"] == current.send_id)
            .and_then(|context| {
                serde_json::from_value::<LlmRunnerSendResponse>(
                    context["brocaSend"]["receipt"].clone(),
                )
                .ok()
            });
        if let Some(wait) = receipt
            .as_ref()
            .and_then(LlmRunnerSendResponse::spending_wait_not_delivered)
        {
            self.settle_consult_spending_wait(ports, current, wait, now);
            return true;
        }
        match receipt {
            Some(
                LlmRunnerSendResponse::Active { .. }
                | LlmRunnerSendResponse::Paused { .. }
                | LlmRunnerSendResponse::Finished { .. },
            ) => {
                attempt_write_applied(
                    &current.attempt_id,
                    "saved send receipt",
                    ports.store().transition_llm_attempt(
                        &current.attempt_id,
                        AttemptTrigger::SendAcknowledged,
                        now,
                    ),
                );
                true
            }
            Some(LlmRunnerSendResponse::NotDelivered { reason }) if reason == "host_refused" => {
                self.fail_host_refused_consult_send(ports, current, now);
                true
            }
            _ => false,
        }
    }

    pub(super) async fn recover_prepared_send_journal(
        &self,
        ports: Arc<dyn CampaignPorts>,
        root: &Path,
        attempt: &LlmAttemptRecord,
        current: &LlmAttemptRecord,
        now: i64,
    ) -> bool {
        if self.settle_consult_spend_refusal(ports.as_ref(), current, now) {
            return true;
        }
        if self.settle_saved_prepared_receipt(ports.as_ref(), current, now) {
            return true;
        }
        let receipt = saved_runner_receipt(current);
        let waiting = receipt
            .as_ref()
            .and_then(LlmRunnerSendResponse::runner_wait);
        if waiting.is_none() {
            match can_follow(ports.as_ref(), Some(current), current) {
                Ok(false) => return false,
                Ok(true) => {}
                Err(error) => {
                    self.settle_failed_consult_send(ports, attempt, current, error, now_ms())
                        .await;
                    return true;
                }
            }
        }
        // A journaled send needs its original runner, not a fresh capability check.
        let consumer = match self
            .work
            .llm_runner_consumer_for_placement(&Self::consult_worker_placement(current))
            .await
        {
            Ok(consumer) => consumer,
            Err(error) => {
                if let Some(wait) = waiting {
                    if wait.is_spending_wait() {
                        self.spending_send_status_missing(ports.as_ref(), current, false, now);
                    } else {
                        self.settle_runner_send_wait(ports.as_ref(), current, wait, now);
                    }
                    return true;
                }
                self.defer_blocked_prepared_send(
                    ports.as_ref(),
                    attempt,
                    error.code,
                    error.message,
                    now,
                );
                return true;
            }
        };
        let send = tokio::time::timeout(
            Duration::from_secs(10),
            self.follow_consult_attempt_with_body(
                ports.as_ref(),
                root,
                &consumer,
                current,
                Some(current),
            ),
        )
        .await;
        self.settle_prepared_consult_delivery(ports, root, &consumer, attempt, current, send, now)
            .await;
        true
    }

    pub(super) async fn settle_prepared_consult_delivery(
        &self,
        ports: Arc<dyn CampaignPorts>,
        root: &Path,
        consumer: &LlmRunnerConsumer,
        attempt: &LlmAttemptRecord,
        attempt_for_send: &LlmAttemptRecord,
        send: Delivery,
        now: i64,
    ) {
        if matches!(&send, Ok(Err(LlmRunnerConsumerError::Module { code, .. }))
            if code == cortexkit_role_llm_runner::errors::SPEND_LIMIT_REACHED)
            && self.settle_consult_spend_refusal(ports.as_ref(), attempt_for_send, now)
        {
            return;
        }
        match send {
            Ok(Ok(response)) => {
                if self.names_catalog_refusal(&response)
                    && self
                        .hold_undelivered_seat_send(
                            ports.as_ref(),
                            root,
                            consumer,
                            attempt_for_send,
                            now,
                        )
                        .await
                {
                    return;
                }
                if let Err(error) = self
                    .record_consult_send_receipt(
                        ports.as_ref(),
                        root,
                        consumer,
                        attempt_for_send,
                        &response,
                    )
                    .await
                {
                    eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: could not persist consult send receipt: {error}");
                    return;
                }
                if matches!(&response, LlmRunnerSendResponse::NotDelivered { reason }
                    if reason == cortexkit_role_llm_runner::send::REASON_SPEND_LIMIT_REACHED)
                    && self.settle_consult_spend_refusal(ports.as_ref(), attempt_for_send, now)
                {
                    return;
                }
                if let Some(wait) = response.runner_wait() {
                    self.settle_runner_send_wait(ports.as_ref(), attempt_for_send, wait, now);
                    return;
                }
                if let Some(wait) = response.spending_wait_not_delivered() {
                    self.settle_consult_spending_wait(ports.as_ref(), attempt_for_send, wait, now);
                    return;
                }
                if matches!(
                    &response,
                    LlmRunnerSendResponse::Active { .. } | LlmRunnerSendResponse::Finished { .. }
                ) {
                    match tokio::time::timeout(Duration::from_secs(2), Box::pin(self.verify_applied_panel_plan(
                        ports.as_ref(), root, consumer, attempt_for_send,
                    ))).await {
                        Ok(Ok(())) => {}
                        Ok(Err(error)) => eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: could not verify applied panel plan: {error}"),
                        Err(_) => eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: applied panel plan lookup timed out"),
                    }
                }
                if matches!(&response, LlmRunnerSendResponse::NotDelivered { reason } if reason == "host_refused")
                {
                    self.fail_host_refused_consult_send(ports.as_ref(), attempt, now);
                    return;
                }
                if matches!(response, LlmRunnerSendResponse::Unknown) {
                    attempt_write_applied(
                        &attempt.attempt_id,
                        "unknown send outcome",
                        ports
                            .store()
                            .record_attempt_unknown_send(&attempt.attempt_id),
                    );
                }
                attempt_write_applied(
                    &attempt.attempt_id,
                    "transition_llm_attempt",
                    ports.store().transition_llm_attempt(
                        &attempt.attempt_id,
                        AttemptTrigger::SendAcknowledged,
                        now,
                    ),
                );
            }
            Ok(Err(error)) if error.is_final_send_unknown() => {
                self.end_unknown_seat(ports.as_ref(), attempt, now);
            }
            ref missing
                if saved_runner_receipt(attempt_for_send)
                    .as_ref()
                    .and_then(LlmRunnerSendResponse::runner_wait)
                    .is_some_and(RunnerSendWait::is_spending_wait) =>
            {
                let gone = matches!(missing, Ok(Err(error)) if consumer.recovery_for(error) == Some(prefrontal_base::runner_outage::RunnerRecovery::Gone));
                self.spending_send_status_missing(ports.as_ref(), attempt_for_send, gone, now);
            }
            Ok(Err(error)) => {
                if self.hold_refused_seat_send(ports.as_ref(), attempt_for_send, &error) {
                    return;
                }
                if matches!(&error, LlmRunnerConsumerError::Module { method, code, .. }
                    if method == "session.send" && code == "media_unsupported")
                {
                    match ports
                        .store()
                        .retry_prepared_picture_send_without_uploads(attempt_for_send, now)
                    {
                        Ok(true) => {
                            self.kick_consult(ports.as_ref(), attempt.consult_id.clone());
                            return;
                        }
                        Ok(false) => {}
                        Err(error) => {
                            eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: could not record picture send refusal: {error}");
                            return;
                        }
                    }
                }
                if let Some(wait) = saved_runner_receipt(attempt_for_send)
                    .as_ref()
                    .and_then(LlmRunnerSendResponse::runner_wait)
                {
                    self.settle_runner_send_wait(ports.as_ref(), attempt_for_send, wait, now);
                    return;
                }
                if error.is_daemon_refusal()
                    && self.defer_unsent_runner_outage(ports.as_ref(), attempt, now)
                {
                    return;
                }
                self.settle_failed_consult_send(ports, attempt, attempt_for_send, error, now_ms())
                    .await;
            }
            Err(_) => {
                if let Some(wait) = saved_runner_receipt(attempt_for_send)
                    .as_ref()
                    .and_then(LlmRunnerSendResponse::runner_wait)
                {
                    self.settle_runner_send_wait(ports.as_ref(), attempt_for_send, wait, now);
                    return;
                }
                let delay = 1_000_i64.saturating_mul(1_i64 << attempt.probe_attempts.min(6));
                let retry_at = now.saturating_add(delay);
                log_prepared_attempt_deferred(
                    attempt,
                    retry_at,
                    "session.send did not answer within 10 seconds",
                );
                attempt_write_applied(
                    &attempt.attempt_id,
                    "reschedule_llm_attempt",
                    ports
                        .store()
                        .reschedule_llm_attempt(&attempt.attempt_id, retry_at, now),
                );
            }
        }
    }

    fn fail_host_refused_consult_send(
        &self,
        ports: &dyn CampaignPorts,
        attempt: &LlmAttemptRecord,
        now: i64,
    ) {
        attempt_write_applied(
            &attempt.attempt_id,
            "host refused send",
            ports.store().fail_llm_attempt_send(
                &attempt.attempt_id,
                &json!({"code":"host_refused", "class":"permanent", "reason":"host_refused"})
                    .to_string(),
                now,
            ),
        );
        self.kick_consult(ports, attempt.consult_id.clone());
    }
}
