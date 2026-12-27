//! Runtime access to wakes and wake health.

use super::ManagerRuntime;
use crate::clock::now_ms;
use crate::schedule_driver_contract;
use prefrontal_core_store::agent_registry::AgentRow;
use std::sync::Arc;

impl ManagerRuntime {
    /// Run one wake recovery pass, then publish the updated board lane status.
    pub async fn run_wake_external_events_recovery(
        self: &Arc<Self>,
    ) -> (schedule_driver_contract::RecoveryPassResult, usize) {
        let result = self
            .wake_external_events_runtime_run_wake_external_events_recovery()
            .await;
        self.publish_board_lane_statuses(now_ms());
        result
    }

    /// Turn due occurrences into queued wake deliveries.
    pub(super) fn wake_external_events_schedule_rows(
        &self,
        now: i64,
        _budget: schedule_driver_contract::RecoveryBudget,
    ) -> usize {
        self.wake_external_events.schedule_due_wakes(
            &self.store,
            now,
            self.parked_owner_backstop_ms(),
            |session_id| self.work.session_directory_for_session(session_id),
        )
    }

    /// A missing registry row alone does not establish that an agent is gone.
    /// Only durable cleanup needs a snapshot that includes terminal rows.
    pub fn wake_agents(&self, include_gone: bool) -> Result<Arc<[AgentRow]>, String> {
        self.store
            .reconciliation_agent_rows(include_gone)
            .map_err(|e| e.to_string())
    }

    pub fn wake_replan_notify(&self, agent: &str) -> Arc<tokio::sync::Notify> {
        self.wake_external_events.replan_notify(agent)
    }

    pub fn forget_wake_replan(&self, agent: &str) {
        self.wake_external_events.forget_replan(agent)
    }

    /// Entry point for invoking the private wake recovery driver.
    pub(super) async fn wake_external_events_runtime_run_wake_external_events_recovery(
        self: &Arc<Self>,
    ) -> (schedule_driver_contract::RecoveryPassResult, usize) {
        use schedule_driver_contract::DomainDriver;

        let mut driver = self.wake_external_events.recovery_driver(Arc::clone(self));
        let budget = schedule_driver_contract::RecoveryBudget::new(
            std::num::NonZeroUsize::new(200).expect("wake recovery budget is non-zero"),
        );
        let result = driver.run_recovery_pass(budget).await;
        (result, driver.take_processed())
    }

    /// Agents whose wakes have been held by failing status probes for at least
    /// the health threshold, oldest run first.
    pub fn wake_probe_failures_past_threshold(
        &self,
        now: i64,
    ) -> Vec<(String, crate::wake_external_events::WakeProbeFailure)> {
        let mut rows = self
            .wake_probe_failures
            .lock()
            .expect("wake probe failures poisoned")
            .iter()
            .filter(|(_, failure)| {
                now.saturating_sub(failure.since_ms)
                    >= crate::wake_external_events::WAKE_PROBE_FAILURE_HEALTH_MS
            })
            .map(|(agent, failure)| (agent.clone(), failure.clone()))
            .collect::<Vec<_>>();
        rows.sort_by(|a, b| a.1.since_ms.cmp(&b.1.since_ms).then_with(|| a.0.cmp(&b.0)));
        rows
    }
}
