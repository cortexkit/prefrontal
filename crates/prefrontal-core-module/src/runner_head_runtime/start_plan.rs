use prefrontal_core_store::runner_head::RunnerHeadBinding;
use subc_protocol::ErrorBody;

use super::{plan_refresh, refuse, AdoptRequest, ManagerRuntime};
use super::{RunnerHeadPlanTarget, RunnerHeadStartBackend};

/// How often a start composes its plan when something it was composed from
/// changes meanwhile. A module that doesn't answer holds a composition up for
/// about ten seconds, and a new hire's packages arrive in just that time.
pub(super) const COMPOSITIONS: usize = 3;

/// The plan a start was composed from is out of date before it is recorded.
/// Nothing went to the runner, so a new plan can take its place.
pub(crate) const CONFIGURATION_CHANGED: &str = "configuration_changed";

impl ManagerRuntime {
    /// Compose the first plan of a head's new session and record it in
    /// `binding`, whose plan is still empty.
    pub(super) async fn admit_start_plan(
        &self,
        backend: &dyn RunnerHeadStartBackend,
        request: &AdoptRequest,
        target: &RunnerHeadPlanTarget,
        binding: &RunnerHeadBinding,
        probe: bool,
    ) -> Result<RunnerHeadBinding, ErrorBody> {
        let mut composed = 1;
        loop {
            match self
                .admit_start_plan_once(backend, request, target, binding, probe)
                .await
            {
                Err(error) if error.code == CONFIGURATION_CHANGED && composed < COMPOSITIONS => {
                    tracing::info!(agent_id = %binding.agent_id, composed, "a start's plan was out of date before it was recorded, so it is composed again");
                    composed += 1;
                }
                result => return result,
            }
        }
    }

    async fn admit_start_plan_once(
        &self,
        backend: &dyn RunnerHeadStartBackend,
        request: &AdoptRequest,
        target: &RunnerHeadPlanTarget,
        binding: &RunnerHeadBinding,
        probe: bool,
    ) -> Result<RunnerHeadBinding, ErrorBody> {
        // A head's compaction is fixed when its session starts, so a fresh
        // start asks for it. Composition still adds the item only for a
        // benchmarked runner and provider pair that both declare compaction,
        // and logs which check refused otherwise.
        let plan = if probe {
            backend.compose_probe(request, target, true).await?
        } else {
            backend.compose_start(request, target, true).await?
        };
        let mut binding = binding.clone();
        binding.plan = plan.value;
        binding.plan_identity = plan.identity;
        let now = crate::clock::now_ms();
        let binding = plan_refresh::admit_plan(
            &self.store,
            &binding,
            probe,
            now,
            plan.catalog_guard.as_ref(),
            plan.head_route_projection,
            plan.left_out_providers,
        )?;
        self.store
            .record_typed_runner_head_app_server(&binding, &plan.app_server_state, now)
            .map_err(|error| refuse("runner_head_store", error.to_string()))?;
        Ok(binding)
    }
}
