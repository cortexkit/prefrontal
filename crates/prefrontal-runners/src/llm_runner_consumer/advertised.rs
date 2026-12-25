//! Features the runner lists in its `role.describe` reply, read from the
//! cached description of the current connection.

use super::{mode3_capability_advertised, LlmRunnerConsumer};

impl LlmRunnerConsumer {
    /// Whether the connected Broca admits sessions from a fetch plan: its
    /// `role.describe` declares the `plans` group. A failed read answers no, and
    /// a Broca mason launch then fails by name rather than sending without a plan.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn plans_advertised(&self) -> bool {
        self.plan_feature_advertised(
            &self.plan_gate,
            crate::fetch_plan::admission::describe_advertises_plans,
        )
        .await
    }

    /// The step-transform hooks the runner lists in `role.describe.step_hooks`.
    pub async fn step_hooks_advertised(&self) -> crate::fetch_plan::plan::StepHooks {
        self.role_description(self.connection_epoch())
            .await
            .map(|reply| crate::fetch_plan::plan::StepHooks::from_describe(&reply))
            .unwrap_or_default()
    }

    pub async fn mode3_feature_advertised(&self, capability: &str) -> bool {
        self.role_description(self.connection_epoch())
            .await
            .is_some_and(|reply| mode3_capability_advertised(&reply, capability))
    }

    /// Every group the runner declares, or `None` while its description can't
    /// be read.
    pub async fn declared_groups(&self) -> Option<Vec<String>> {
        let reply = self.role_description(self.connection_epoch()).await?;
        crate::runner_head::declared_groups(&reply)
    }

    /// Whether the runner honours a plan's `readers`, so an app named there can
    /// open the session.
    pub async fn app_readers_advertised(&self) -> bool {
        self.role_description(self.connection_epoch())
            .await
            .is_some_and(|reply| {
                crate::fetch_plan::admission::describe_advertises_app_readers(&reply)
            })
    }
}
