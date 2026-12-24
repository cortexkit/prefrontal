use super::{
    subscription_key_for, ManagerRuntime, RunnerHeadDescribeCache, RunnerHeadSubscription,
    ScopedRunnerHeadObservationPort,
};
use crate::subscription_hub::SubscriptionFuture;
use prefrontal_core_store::{
    runner_head::RunnerHeadSubscriptionBinding, session_scope::SessionScopeKind,
};
use std::{collections::HashMap, sync::Arc};
use tokio::sync::Notify;

impl ManagerRuntime {
    pub(super) fn reconcile_runner_head_subscriptions(
        self: &Arc<Self>,
        last_failures: &mut HashMap<String, String>,
    ) -> Result<(), String> {
        let bindings = self
            .store
            .live_runner_head_subscription_bindings()
            .map_err(|e| e.to_string())?;
        self.retain_runner_head_subscriptions(&bindings);
        let mut failures = HashMap::new();
        for binding in bindings {
            if let Err(error) = self.reconcile_runner_head_subscription(&binding) {
                if last_failures.get(&binding.agent_id) != Some(&error) {
                    tracing::warn!(agent_id = %binding.agent_id, %error, "Runner head subscription reconciliation failed");
                }
                failures.insert(binding.agent_id, error);
            }
        }
        // Forget recovered or removed heads so a later failure can be reported again.
        *last_failures = failures;
        Ok(())
    }

    fn reconcile_runner_head_subscription(
        self: &Arc<Self>,
        binding: &RunnerHeadSubscriptionBinding,
    ) -> Result<(), String> {
        if self
            .subscription_hub()
            .has_task_lifecycle_subscription(&subscription_key_for(binding))
        {
            return Ok(());
        }
        let Some(full) = self
            .store
            .runner_head_binding(&binding.agent_id)
            .map_err(|e| e.to_string())?
        else {
            return Ok(());
        };
        // A replacement between the two snapshots is picked up on the next reconcile.
        if RunnerHeadSubscriptionBinding::from(&full) != *binding {
            return Ok(());
        }
        let full = full.without_plan_body();
        let port = Arc::new(ScopedRunnerHeadObservationPort {
            runtime: Arc::downgrade(self),
            binding: full.clone(),
            describe_cache: RunnerHeadDescribeCache::tracked(),
        });
        self.ensure_runner_head_subscription(full, port)
    }
}

impl RunnerHeadSubscription {
    pub(super) fn wake_on_scope_rebind(&self) -> SubscriptionFuture<'_> {
        let bound = format!("{}:{}", self.binding.harness, self.binding.native_session);
        let scope = move || {
            self.store
                .session_scope_for_agent(&self.binding.agent_id)
                .ok()
                .flatten()
                .filter(|row| {
                    row.kind == SessionScopeKind::Head
                        && row.removed_at.is_none()
                        && row.bound_session.as_deref() == Some(bound.as_str())
                })
                .map(|row| (row.scope_ref, row.scope_epoch))
        };
        // Snapshot before opening, but only listen if the attempt is refused.
        // Subscribe before rechecking so a commit during the open is not lost.
        let before = scope();
        Box::pin(async move {
            let changes = self.store.change_feed().subscribe(Some(&["session_scope"]));
            let ready = Arc::new(Notify::new());
            let signal = Arc::clone(&ready);
            changes.set_waker(Arc::new(move || signal.notify_one()));
            loop {
                changes.take();
                if scope().is_some_and(|current| Some(&current) != before.as_ref()) {
                    return;
                }
                ready.notified().await;
            }
        })
    }
}
