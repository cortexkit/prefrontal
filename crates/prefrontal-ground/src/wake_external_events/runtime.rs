//! Runtime declarations physically owned by the wake delivery and recovery domain.
//!
//! These macros expand only at the composition-root boundary, preserving the
//! declarations' private-name resolution without returning domain state.

/// How long an agent's wake delivery may be held by failing status probes
/// before core's health turns degraded and names the agent.
pub const WAKE_PROBE_FAILURE_HEALTH_MS: i64 = 15 * 60 * 1_000;

/// One agent whose wakes are held because the host cannot answer the session
/// status probe. A held wake is never delivered blind; this record only makes
/// the hold visible.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WakeProbeFailure {
    pub session_id: String,
    /// When the current unbroken run of probe failures began.
    pub since_ms: i64,
    /// Creation time of the oldest fire the failing probe is holding back.
    pub oldest_fire_created_at: i64,
    /// The latest probe failure, as the probe reported it.
    pub cause: String,
}
prefrontal_core::held_bytes!(WakeProbeFailure { session_id });

#[macro_export]
macro_rules! wake_external_events_runtime_methods {
    () => {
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

        pub fn replan_wakes_now(&self) {
            self.wake_external_events.replan_all();
        }

        /// Entry point for invoking the private wake recovery driver.
        pub async fn wake_external_events_runtime_run_wake_external_events_recovery(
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

        /// Arm durable schedules and move due occurrences into wake_fire.
        /// Schedule producers have no per-row limit. Their returned
        /// counts tell the recovery driver whether to request another pass, rather
        /// than enforcing a shared work-item cap here.
        fn wake_external_events_runtime_schedule_rows(
            &self,
            now: i64,
            _budget: schedule_driver_contract::RecoveryBudget,
        ) -> usize {
            match self.wake_external_events.run_schedule_pass(
                &self.store,
                now,
                self.parked_owner_backstop_ms(),
                |session_id| self.work.session_directory_for_session(session_id),
            ) {
                Ok(report) => {
                    if let Some(next_fire_at) = report.next_fire_at {
                        self.wake_external_events
                            .note_next_recovery_at(next_fire_at);
                    }
                    report.fired
                }
                Err(error) => {
                    eprintln!(
                        "[{}] WARN: wake schedule pass failed: {error}",
                        prefrontal_core::MODULE_ID
                    );
                    0
                }
            }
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
    };
}

#[macro_export]
macro_rules! wake_external_events_runtime_items {
    () => {};
}

pub use crate::wake_external_events_runtime_items;
pub use crate::wake_external_events_runtime_methods;
