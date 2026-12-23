use super::*;
use prefrontal_base::routing_wait::MAX_ROUTING_WAIT_MS;

impl CampaignService {
    pub(super) fn prepared_selection_readiness_pending(
        &self,
        ports: &dyn CampaignPorts,
        attempt: &LlmAttemptRecord,
        prior: Option<&RoutingWait>,
        now: i64,
    ) -> bool {
        let Some(wait) = prior.filter(|wait| wait.is_selection_readiness_wait()) else {
            return false;
        };
        if now >= wait.deadline {
            attempt_write_applied(
                &attempt.attempt_id,
                "selection readiness wait exhausted",
                ports
                    .store()
                    .fail_llm_attempt_send(&attempt.attempt_id, &wait.expired_json(), now),
            );
            self.kick_consult(ports, attempt.consult_id.clone());
            return true;
        }
        now < wait.retry_at
    }

    pub(super) fn defer_prepared_selection_readiness(
        &self,
        ports: &dyn CampaignPorts,
        attempt: &LlmAttemptRecord,
        prior: Option<&RoutingWait>,
        error: &str,
        now: i64,
    ) -> bool {
        let budget = prior.filter(|wait| wait.reason != ROUTING_OUTAGE);
        let deadline = budget.map_or(now.saturating_add(MAX_ROUTING_WAIT_MS), |wait| {
            wait.deadline
        });
        let probes = budget.map_or(0, |wait| wait.refused_probes);
        let Some(wait) = RoutingWait::select_after(error, now, deadline, probes)
            .filter(RoutingWait::is_selection_readiness_wait)
        else {
            return false;
        };
        attempt_write_applied(
            &attempt.attempt_id,
            "selection readiness deferral",
            ports.store().defer_routing_attempt(
                &attempt.attempt_id,
                &wait.error_json(),
                wait.retry_at,
            ),
        );
        ports.rearm_recovery(RecoveryRearmSite::ConsultRoutingWait);
        true
    }
}
