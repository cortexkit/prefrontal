use super::*;

// Keep the routing decision for attempts already stopped by an older daemon.
pub(crate) const ACCOUNT_PAUSE_EXCEEDS_DEADLINE: &str = "account_pause_exceeds_deadline";

impl CampaignService {
    pub(super) fn handle_member_account_pause(
        &self,
        ports: &dyn CampaignPorts,
        attempt: &LlmAttemptRecord,
        status: &LlmRunnerStatusSnapshot,
        now: i64,
    ) -> bool {
        let Some(resume_at) = status.account_limit_resume_ms() else {
            return false;
        };
        if attempt.phase != ConsultPhase::Fanout || member_slot(&attempt.subject_key).is_none() {
            return false;
        }
        // Probe the same run by the reset time, or earlier to notice runner loss.
        // Once the reset passes, poll for the runner's resume.
        let next = if resume_at > now {
            resume_at.min(now.saturating_add(CONSULT_EVENT_BACKSTOP_MS))
        } else {
            now.saturating_add(1_000)
        };
        attempt_write_applied(
            &attempt.attempt_id,
            "refresh account-limit pause",
            ports
                .store()
                .refresh_llm_attempt(&attempt.attempt_id, next, now),
        );
        true
    }
}
