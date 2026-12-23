//! A campaign whose citations can't be checked waits for the project registry or
//! Git. That says nothing about the citations, so it neither ends the campaign nor
//! sends a finished reply back to its model.

use super::*;
use crate::spec::slice_evidence::UncheckedCitations;
use prefrontal_base::routing_wait::{RoutingWait, CITATIONS_UNCHECKED};
use prefrontal_core::consult::ConsultRecord;

/// How long a campaign waits before its citations are checked again.
const RECHECK_MS: i64 = 30_000;

impl CampaignService {
    /// Store the wait, which `work show` names and which nothing limits: a restarted
    /// registry answers again, and so does Git. Returns the time of the next check.
    pub(crate) fn hold_for_unchecked_citations(
        &self,
        ports: &dyn CampaignPorts,
        consult: &ConsultRecord,
        unchecked: &UncheckedCitations,
    ) -> i64 {
        let now = ports.recovery_clock().now_ms();
        let retry_at = now.saturating_add(RECHECK_MS);
        // A check that fails again belongs to the wait that is already stored.
        let since = ports
            .store()
            .consult_routing_wait(&consult.consult_id)
            .ok()
            .flatten()
            .and_then(|raw| serde_json::from_str::<Value>(&raw).ok())
            .filter(|stored| stored["code"] == CITATIONS_UNCHECKED)
            .and_then(|stored| stored["since"].as_i64())
            .unwrap_or(now);
        let wait = RoutingWait {
            reason: CITATIONS_UNCHECKED.into(),
            retry_at,
            deadline: i64::MAX,
            refused_probes: 0,
            provider_gave_no_reset: false,
            reading_resets_at_ms: None,
            provider_resets_at_ms: None,
            pinned_route: None,
            review_hold: None,
        };
        let mut stored: Value =
            serde_json::from_str(&wait.error_json()).expect("routing wait is JSON");
        stored["since"] = json!(since);
        stored["message"] = json!(unchecked.wait_text(since));
        if let Err(error) = ports.store().defer_consult_routing_in_epoch(
            &consult.consult_id,
            consult.phase_epoch,
            Some(&stored.to_string()),
            Some(retry_at),
            || None,
        ) {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: citation wait of {} was not stored: {error}",
                consult.consult_id
            );
        }
        self.consult.clear_drive_failure(&consult.consult_id);
        ports.rearm_recovery(RecoveryRearmSite::ConsultRoutingWait);
        retry_at
    }
}
