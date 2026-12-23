use std::time::Duration;

use super::*;

impl FlowReconciler {
    /// Retire the built-in copies as soon as the saved selection authorizes
    /// the handoff. A runner may not apply its new plan until much later.
    pub async fn retire_swe_head_builtin_copies(
        self: &Arc<Self>,
        agent: &str,
        now: i64,
    ) -> Result<(), ErrorBody> {
        let retirement = async {
            // Direct reconciliation ends the bound template and launches the
            // durable board-tidy remove. Wait for its reply without the agent lock.
            self.reconcile_agent(agent, PackageCardTrigger::Reconcile, now, false)
                .await?;
            loop {
                let reply = self.swe_head_removal_reply.notified();
                tokio::pin!(reply);
                reply.as_mut().enable();
                if !self
                    .store
                    .swe_head_builtin_retirement_pending(agent)
                    .map_err(error)?
                {
                    return Ok(());
                }
                reply.await;
            }
        };
        let result = tokio::time::timeout(Duration::from_secs(10), retirement)
            .await
            .unwrap_or_else(|_| Err(error("swe_head_builtin_retirement_pending")));
        if result.is_err() {
            self.record_retry(agent, now_ms() + 1_000, PackageCardTrigger::Reconcile);
        }
        result
    }
}
