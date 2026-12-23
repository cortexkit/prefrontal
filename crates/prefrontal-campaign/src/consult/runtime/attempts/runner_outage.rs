use super::*;
use prefrontal_base::task_lifecycle::runner_wait::{RunnerOutage, OUTAGE_FAILURE};

pub(super) fn unsent(attempt: &LlmAttemptRecord) -> bool {
    let send = attempt
        .registry_context_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok());
    attempt.state == LlmAttemptState::Prepared
        && attempt.sent_at.is_none()
        && !consult_send_outcome_unknown(attempt)
        && send.as_ref().is_none_or(|context| {
            context["brocaSend"]["receipt"].is_null()
                && (context["brocaSend"]["sendId"].is_null()
                    || !context["brocaSend"]["refusal"].is_null())
        })
}

impl CampaignService {
    fn unsent_runner_outage(&self, attempt: &LlmAttemptRecord) -> Option<RunnerOutage> {
        if !unsent(attempt) {
            return None;
        }
        self.work
            .runner_outage_for(&Self::consult_worker_placement(attempt).module)
    }

    pub(super) fn fail_if_unsent_runner_gone(
        &self,
        ports: &dyn CampaignPorts,
        attempt: &LlmAttemptRecord,
        now: i64,
    ) -> bool {
        if self
            .unsent_runner_outage(attempt)
            .is_some_and(|outage| outage.is_gone())
        {
            self.fail_unsent_outage(ports, attempt, now);
            true
        } else {
            false
        }
    }

    pub(super) fn defer_unsent_runner_outage(
        &self,
        ports: &dyn CampaignPorts,
        attempt: &LlmAttemptRecord,
        now: i64,
    ) -> bool {
        let Some(outage) = self.unsent_runner_outage(attempt) else {
            return false;
        };
        if outage.is_gone() {
            self.fail_unsent_outage(ports, attempt, now);
        } else {
            // Recheck while the daemon expects the runner to return.
            let until = now.saturating_add(5_000);
            attempt_write_applied(
                &attempt.attempt_id,
                "wait for runner outage",
                ports
                    .store()
                    .pause_llm_attempt_for_runner(&attempt.attempt_id, until),
            );
        }
        true
    }

    fn fail_unsent_outage(&self, ports: &dyn CampaignPorts, attempt: &LlmAttemptRecord, now: i64) {
        if !ports
            .store()
            .get_llm_attempt(&attempt.attempt_id)
            .ok()
            .flatten()
            .as_ref()
            .is_some_and(unsent)
        {
            return;
        }
        let detail = json!({"code":"runner_unavailable","detail":OUTAGE_FAILURE}).to_string();
        if attempt_write_applied(
            &attempt.attempt_id,
            "runner is gone",
            ports
                .store()
                .fail_llm_attempt_send(&attempt.attempt_id, &detail, now),
        ) {
            self.kick_consult(ports, attempt.consult_id.clone());
        }
    }
}

pub(super) fn store_attempt_outage_refusal(
    ports: &dyn CampaignPorts,
    attempt: &LlmAttemptRecord,
    error: &LlmRunnerConsumerError,
) -> Result<(), LlmRunnerConsumerError> {
    if let LlmRunnerConsumerError::Module {
        method,
        code,
        message,
        detail,
    } = error
    {
        let body =
            json!({"method":method,"code":code,"message":message,"detail":detail}).to_string();
        ports
            .store()
            .record_attempt_broca_refusal(&attempt.session_id, &attempt.send_id, Some(&body))
            .map_err(|error| LlmRunnerConsumerError::Message(error.to_string()))?;
    }
    Ok(())
}
