use super::*;
use crate::llm_runner_consumer::{LlmRunnerCancelOutcome, LlmRunnerStatusSnapshot};
use cortexkit_role_llm_runner::{awaits::AwaitParty, capabilities, run::RunReason};

const MIN_WAIT_MS: u64 = 60_000;
const MAX_REROUTES_PER_TASK: usize = 2;

pub(super) fn rerouted() -> StageError {
    StageError {
        code: "provider_retry_rerouted".into(),
        message: crate::sidekick_task_progress::PROVIDER_RETRY_REROUTE_TEXT.into(),
        detail: None,
        transient: None,
    }
}

pub(super) fn retry_at(status: &LlmRunnerStatusSnapshot) -> Option<u64> {
    if !matches!(
        status.state,
        Some(LlmRunnerLineageRunState::Active | LlmRunnerLineageRunState::Paused)
    ) {
        return None;
    }
    let wait = status.awaits.as_ref()?.contract_fields();
    // llm-runner 0.10.22 has no Provider variant on AwaitParty. Once the
    // contract types that party, match the variant instead of its open value.
    if !matches!(wait.party, AwaitParty::Unknown(ref party) if party == "provider")
        || wait.reason != Some(RunReason::ProviderRetry)
    {
        return None;
    }
    wait.next_ms
}

pub(super) struct ReservedRoute {
    pub(super) backend: BrocaLanesBackend,
    pub(super) choice: Option<RouteChoice>,
    pub(super) unused: StageError,
}

impl Drop for ReservedRoute {
    fn drop(&mut self) {
        if let Some(choice) = self.choice.take() {
            self.backend
                .settle_route(&choice, RouteSettlement::NotReached(self.unused.clone()));
        }
    }
}

impl BrocaSession {
    pub(super) async fn try_provider_retry(
        &self,
        status: &LlmRunnerStatusSnapshot,
        run: Option<&str>,
        checked: &mut Option<u64>,
    ) -> Option<RouteChoice> {
        let run = run?;
        let retry =
            retry_at(status).filter(|at| at.saturating_sub(now_ms() as u64) > MIN_WAIT_MS)?;
        if *checked == Some(retry) {
            return None;
        }
        *checked = Some(retry);
        let shared = &self.shared;
        let task = self.slot.task;
        let used = shared
            .provider_retry_reroutes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&task)
            .copied()
            .unwrap_or(0);
        // Review groups have separate routes, but run in order within one task.
        let recovered = shared.recovery.as_ref().ok()?.provider_retry_reroutes(task);
        if used + recovered >= MAX_REROUTES_PER_TASK || self.has_submitted() {
            return None;
        }
        if !self
            .consumer
            .advertised_groups()
            .await
            .iter()
            .any(|group| group == capabilities::RUN_CANCEL)
        {
            return None;
        }

        let mut exclusions = self.route_exclusions.clone();
        for key in self.journal.route.exclusion_keys() {
            if !exclusions.contains(&key) {
                exclusions.push(key);
            }
        }
        let backend = BrocaLanesBackend {
            shared: shared.clone(),
            routing_root: self.routing_root.clone(),
        };
        // Ask routing before stopping the run. A refused selection leaves the
        // original run and its admission in place.
        let choice = backend
            .route(self.slot.lane, exclusions.clone())
            .await
            .ok()?;
        let mut unused = rerouted();
        unused.code = "provider_retry_replacement_unused".into();
        let mut reserved = ReservedRoute {
            backend,
            choice: Some(choice),
            unused,
        };
        let choice = reserved.choice.as_ref()?;
        if choice
            .exclusion_keys()
            .iter()
            .any(|key| exclusions.contains(key))
            || (choice.model.provider == self.model.provider
                && choice.model.model == self.model.model)
            || retry <= now_ms() as u64
            || self.has_submitted()
        {
            return None;
        }
        let cancelled = shared
            .wait(
                "turn_abort_timeout",
                &self.session_id,
                CLEANUP_TIMEOUT,
                self.consumer.cancel(&self.root, &self.session_id, run),
            )
            .await;
        // If the original run has already ended, harvest its answer rather
        // than assume that it was still in backoff when cancellation arrived.
        if !matches!(cancelled, Ok(Ok(LlmRunnerCancelOutcome::Stopped))) || self.has_submitted() {
            return None;
        }
        *shared
            .provider_retry_reroutes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entry(task)
            .or_default() += 1;
        reserved.choice.take()
    }

    pub(super) fn has_submitted(&self) -> bool {
        self.shared
            .manager
            .sidekick_tools
            .get(&self.session_id)
            .is_some_and(|tools| {
                tools
                    .submitted
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .is_some()
            })
    }
}
