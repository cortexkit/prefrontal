use subc_protocol::ErrorBody;

use crate::{manager_runtime::ManagerRuntime, scenario::refuse};

impl ManagerRuntime {
    /// The runner binding of a scenario probe, also when its last start was refused.
    pub(crate) fn scenario_probe(
        &self,
        agent_id: &str,
    ) -> Result<prefrontal_core_store::runner_head::RunnerHeadBinding, ErrorBody> {
        if !self
            .store
            .runner_head_is_probe(agent_id)
            .map_err(|_| refuse("scenario_store"))?
        {
            return Err(refuse("scenario_not_probe"));
        }
        let binding = self
            .store
            .runner_head_binding(agent_id)
            .map_err(|_| refuse("scenario_store"))?;
        match binding {
            Some(binding) => Ok(binding),
            None => self
                .store
                .runner_head_probe_retry_binding(agent_id)
                .map_err(|_| refuse("scenario_store"))?
                .ok_or_else(|| refuse("scenario_not_probe")),
        }
    }
}
