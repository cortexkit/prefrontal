use super::*;

#[cfg(test)]
mod tests;

impl ManagerRuntime {
    pub(super) async fn replace_retired_head_plan(
        &self,
        mut binding: RunnerHeadBinding,
        port: &dyn RunnerHeadPort,
        describe: &Value,
        locked: bool,
    ) -> Result<RunnerHeadBinding, ErrorBody> {
        use crate::persona::ledger::local_upgrade::check_local_persona_available;
        use crate::runner_head_refresh::{self, Policy};
        let agent = binding.agent_id.clone();
        let unavailable = |error| Self::persona_cutover_unavailable(&agent, error);
        check_local_persona_available(&self.store, &agent).map_err(unavailable)?;
        // A stored SWE head revision is runnable while a catalog plan is pending,
        // even if the old plan did not carry its effective persona options.
        let legacy_swe_head = |binding: &RunnerHeadBinding| -> Result<bool, ErrorBody> {
            let revision =
                crate::persona::ledger::applied_head_revision(&self.store, &binding.agent_id)
                    .map_err(|error| refuse(error.code, error.message))?;
            Ok(revision
                .as_deref()
                .map(|hash| self.store.persona_revision_role(hash))
                .transpose()
                .map_err(option_store_error)?
                .flatten()
                .as_deref()
                == Some("swe-head"))
        };
        if legacy_swe_head(&binding)?
            || !option_delivery::plan_predates_cutover(&self.store, &binding.plan)?
        {
            return Ok(binding);
        }
        let _guard = if locked {
            None
        } else {
            let guard = runner_head_refresh::head_lock(&agent).await;
            binding = self.reload_option_binding(&binding)?;
            if legacy_swe_head(&binding)?
                || !option_delivery::plan_predates_cutover(&self.store, &binding.plan)?
            {
                return Ok(binding);
            }
            Some(guard)
        };
        if binding.adopted_at_ms.is_none()
            || !declares_group(
                describe,
                cortexkit_role_llm_runner::capabilities::SESSION_CHANGE,
            )
        {
            return Err(Self::persona_cutover_unavailable(
                &agent,
                "runner cannot accept a replacement plan",
            ));
        }

        let plan = port
            .recompose_plan(&binding, &binding.plan, true)
            .await
            .map_err(|error| Self::persona_cutover_unavailable(&agent, error))?
            .ok_or_else(|| Self::persona_cutover_unavailable(&agent, "no replacement plan"))?;
        if option_delivery::plan_predates_cutover(&self.store, &plan.value)? {
            return Err(Self::persona_cutover_unavailable(
                &agent,
                "replacement plan predates the cutover",
            ));
        }
        runner_head_refresh::refresh_composed(
            &self.store,
            &binding,
            port,
            &plan,
            Some(Policy::Immediately),
            false,
            crate::clock::now_ms(),
        )
        .await
        .map_err(|error| Self::persona_cutover_unavailable(&agent, error))?;

        // A refresh can return status without changing the runner's bound plan.
        // Only a durably accepted replacement lets a new message through.
        let binding = self.reload_option_binding(&binding)?;
        if option_delivery::plan_predates_cutover(&self.store, &binding.plan)? {
            return Err(Self::persona_cutover_unavailable(
                &agent,
                "replacement plan not accepted",
            ));
        }
        Ok(binding)
    }
}
